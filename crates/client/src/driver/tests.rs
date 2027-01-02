use std::sync::{Arc, Mutex};

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use bao_tree::io::outboard::PreOrderMemOutboard;
use bytes::Bytes;
use decdn_bao_range::{AlignedRange, CHUNK_GROUP_BYTES, IROH_BLOCK_SIZE, RangedStore, align_range};

use super::{
    LegNoProgress, PoolExhausted, SharedPool, contiguous_byte_ranges, drive, first_leg,
    ranges_content_len,
};
use crate::ProgressCallback;
use crate::pacer::{BudgetPacer, PaceDecision, PaceState};
use crate::source::PrimedSource;
use crate::source::{BlobSource, ScriptedSource, SourceFuture};
use crate::{
    ClientRangedStore, Cumulative, PoolContext, PoolLedger, UpstreamPullHeader, UpstreamRefused,
    UpstreamVoucherRejected, VoucherProgress,
};
use decdn_protocol::Coverage;
use decdn_protocol::client::{
    StreamError, StreamResponse, StreamResponseBody, StreamResponseExt, VoucherRejectReason,
};

/// A span with no end, as the cache's bitfield gives the span that holds a
/// blob's last chunk, runs to the end of the blob.
#[test]
fn an_open_span_runs_to_the_end_of_the_blob() {
    use bao_tree::{ChunkNum, ChunkRanges};
    let total = 10 * 1024 + 300;
    assert_eq!(
        contiguous_byte_ranges(&ChunkRanges::from(ChunkNum(0)..), total),
        vec![(0, total)]
    );
    let held = ChunkRanges::from(ChunkNum(0)..ChunkNum(2)) | ChunkRanges::from(ChunkNum(8)..);
    assert_eq!(
        contiguous_byte_ranges(&held, total),
        vec![(0, 2048), (8192, total - 8192)]
    );
    assert_eq!(ranges_content_len(&held, total), 2048 + total - 8192);
}

/// A store that fails a query ends the command as this machine's fault: no
/// source caused it. A range the store refuses as out of bounds is about the
/// request, so it is not marked.
#[test]
fn a_failed_store_query_is_a_local_fault_and_a_bad_range_is_not() {
    let failed = super::store_query_fault(decdn_bao_range::RangedStoreError::Backend(
        "store read failed".into(),
    ));
    assert!(failed.is::<crate::LocalPullFault>(), "{failed:#}");
    assert_eq!(
        crate::classify(&failed),
        crate::Fault::Fatal(crate::FatalScope::Command)
    );

    let bad_range = super::store_query_fault(decdn_bao_range::RangedStoreError::Alignment(
        decdn_bao_range::RangeVerifyError::RangeOutOfBounds {
            offset: 10,
            len: 1,
            blob_size: 4,
        },
    ));
    assert!(!bad_range.is::<crate::LocalPullFault>(), "{bad_range:#}");
}

const GROUP: u64 = CHUNK_GROUP_BYTES;

/// A deterministic (xorshift) blob plus its bao root and full pre-order
/// outboard — the same synth the ranged-store and conformance suites use, so
/// the wire a `ScriptedSource` yields and the bao an `admit` verifies agree.
fn synth_blob(len: usize) -> ([u8; 32], Vec<u8>, Bytes) {
    let mut plaintext = vec![0u8; len];
    let mut x: u32 = 0x9e37_79b9;
    for b in &mut plaintext {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes()[0];
    }
    let ob = PreOrderMemOutboard::create(&plaintext, IROH_BLOCK_SIZE);
    (*ob.root.as_bytes(), plaintext, Bytes::from(ob.data))
}

/// Combined-format bao (8-byte header + body) for `aligned`, ready for
/// `RangedStore::admit`.
fn bao_for(root: [u8; 32], plaintext: &[u8], outboard: Bytes, aligned: &AlignedRange) -> Bytes {
    let s = aligned.fetch_start() as usize;
    let e = aligned.fetch_end() as usize;
    decdn_bao_range::encode_verified_range(root, aligned, &plaintext[s..e], outboard)
        .expect("verifies")
}

/// A fresh in-memory store.
fn fresh_store(root: [u8; 32], total: u64) -> ClientRangedStore {
    ClientRangedStore::in_memory(root, total)
}

/// A healthy buyer context: a huge deposit so the pacer never refuses (the
/// money assertions exercise the gap logic, not funding).
fn healthy_ctx() -> PoolContext {
    let signer = PrivateKeySigner::random();
    PoolContext {
        pool_id: B256::ZERO,
        // Pinned to a non-zero test provider: `send_voucher` fast-fails on
        // `Address::ZERO` (an unpinned lane), so every driver test that
        // actually signs a voucher needs a real-looking address here.
        provider: Address::repeat_byte(0xAB),
        deposit: U256::from(u128::MAX),
        client_signer: Arc::new(signer),
        voucher_domain: decdn_incentive::operator_registry_domain(1, Address::ZERO),
        prior_bytes_delivered: U256::ZERO,
        prior_amount: U256::ZERO,
        client_binding: None,
        capability: None,
        paid_reader: None,
    }
}

/// Admit `aligned` into `store` from a freshly-synthesized outboard — a
/// pre-held range for the gap assertions.
async fn preadmit(
    store: &ClientRangedStore,
    plaintext: &[u8],
    outboard: &Bytes,
    aligned: &AlignedRange,
) {
    let bao = bao_for(store.root(), plaintext, outboard.clone(), aligned);
    store.admit(aligned.clone(), bao).await.expect("preadmit");
}

/// Drive the whole blob and assert: the source opened EXACTLY the contiguous
/// gaps of `missing_ranges(0, 0)` (never the held range), the total bytes
/// opened equal the gap bytes (not the whole blob), the store finalized, and
/// the assembled bytes are byte-exact.
async fn assert_drives_only_gaps(total: u64, held: &[(u64, u64)], expected_gaps: usize) {
    let (root, plaintext, outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    for (off, len) in held {
        let aligned = align_range(*off, *len, total).expect("align held");
        preadmit(&store, &plaintext, &outboard, &aligned).await;
    }

    // The gaps we EXPECT the driver to pull, computed before the drive.
    let missing = store.missing_ranges(0, 0).await.expect("missing");
    let want_gaps = contiguous_byte_ranges(&missing, total);
    assert_eq!(
        want_gaps.len(),
        expected_gaps,
        "scenario shape: expected {expected_gaps} gaps, got {want_gaps:?}"
    );
    let want_gap_bytes: u64 = want_gaps.iter().map(|(_, l)| *l).sum();

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    assert_eq!(source.root(), root);
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    drive(
        &store, &source, &pacer, &ctx, &ledger, root, 0, 0, None, None, None, None,
    )
    .await
    .expect("drive whole blob");

    // THE MONEY ASSERTION: opened == the gaps exactly. Held ranges never
    // opened, so held bytes are never re-pulled and never re-paid.
    assert_eq!(
        source.opened_ranges(),
        want_gaps,
        "the source must open exactly the contiguous gaps, in order"
    );
    assert_eq!(
        source.opened_bytes(),
        want_gap_bytes,
        "bytes opened must equal the gap bytes, not the whole blob"
    );
    assert!(
        source.opened_bytes() < total || held.is_empty(),
        "with a held range, fewer than the whole blob's bytes must be pulled"
    );

    // The blob is complete, finalized, and byte-exact.
    assert!(store.is_complete().await.expect("is_complete"));
    let got = store.read(0, 0).await.expect("read whole blob");
    assert_eq!(
        got.as_ref(),
        plaintext.as_slice(),
        "assembled bytes byte-exact"
    );
}

/// A lane on a shared pool gates on the pool's spend across every lane, not
/// on its own: with the deposit spent elsewhere in the pool, the lane refuses
/// its next leg even though its own ledger has spent almost nothing.
#[tokio::test(start_paused = true)]
async fn a_lane_gates_on_the_pools_shared_spend() {
    let total = 3 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(&ledger));
    let ctx = Arc::new(Mutex::new(healthy_ctx()));
    // Every lane of the pool together spent the whole deposit.
    let spent = || U256::from(u128::MAX);
    let pool = SharedPool {
        spent: &spent,
        quotes: None,
    };
    let pacer = crate::pacer::WindowPacer::new(GROUP);
    let downstream = || super::DownstreamFrontier {
        served_paid: u64::MAX,
        serve_demand: 0,
    };
    let err = drive(
        &store,
        &source,
        &pacer,
        &ctx,
        &ledger,
        root,
        0,
        0,
        None,
        None,
        Some(&downstream),
        Some(&pool),
    )
    .await
    .expect_err("the shared spend refuses the next leg");
    assert!(err.downcast_ref::<PoolExhausted>().is_some(), "{err:#}");
    // The first open is free (no quote yet); the next pass refuses.
    assert_eq!(source.opened_ranges().len(), 1);
}

/// A leg whose proven size differs from the store's bound verifies under its
/// own size: the planner's bound is too small, the leg's range lies inside
/// both sizes, and its bytes land at their offsets. The leg's size proof makes
/// the store's size the true one, though the leg holds no final chunk.
#[tokio::test]
async fn a_leg_whose_claim_differs_from_the_bound_is_ingested_under_its_claim() {
    let truth = 8 * GROUP;
    let bound = 6 * GROUP;
    let (root, plaintext, _) = synth_blob(truth as usize);
    let store = fresh_store(root, bound);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    let ctx = Arc::new(Mutex::new(healthy_ctx()));
    drive(
        &store,
        &source,
        &BudgetPacer::new(),
        &ctx,
        &ledger,
        root,
        4 * GROUP,
        2 * GROUP,
        None,
        None,
        None,
        None,
    )
    .await
    .expect("the leg verifies under its own claim");

    let leg = align_range(4 * GROUP, 2 * GROUP, truth).expect("align");
    assert_eq!(
        &store.present_ranges().await.expect("present"),
        leg.chunk_ranges()
    );
    assert_eq!(
        store
            .read(4 * GROUP, 2 * GROUP)
            .await
            .expect("read")
            .as_ref(),
        &plaintext[(4 * GROUP) as usize..(6 * GROUP) as usize]
    );
    assert_eq!(
        store.proven(),
        Some(truth),
        "the leg's size proof proves the size"
    );
    assert_eq!(store.bound(), truth);
}

/// `first_leg` is exactly the range the drive opens first, both on a fresh
/// blob and on a resume, so a primed pull of it is adopted (#2063).
#[tokio::test]
async fn first_leg_is_the_range_the_drive_opens_first() {
    let total = 4 * GROUP;
    let (root, plaintext, outboard) = synth_blob(total as usize);

    let fresh = fresh_store(root, total);
    assert_eq!(
        first_leg(&fresh, &[(0, 0)], u64::MAX, 0)
            .await
            .expect("first leg"),
        Some(align_range(0, 0, total).expect("align")),
        "a fresh whole-blob drive opens the whole blob"
    );

    let resumed = fresh_store(root, total);
    preadmit(
        &resumed,
        &plaintext,
        &outboard,
        &align_range(0, GROUP, total).expect("align"),
    )
    .await;
    let want = first_leg(&resumed, &[(0, 0)], u64::MAX, 0)
        .await
        .expect("first leg")
        .expect("a gap remains");
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    drive(
        &resumed,
        &source,
        &BudgetPacer::new(),
        &Arc::new(Mutex::new(healthy_ctx())),
        &ledger,
        root,
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await
    .expect("drive");
    assert_eq!(
        source.opened_ranges().first().copied(),
        Some((want.fetch_start(), want.fetch_len()))
    );

    // The cap on held bytes cuts the first leg exactly as it cuts a drawn
    // leg: to the room left under the cap, at any offset.
    assert_eq!(
        first_leg(&fresh, &[(0, 0)], u64::MAX, GROUP)
            .await
            .expect("first leg"),
        Some(align_range(0, GROUP, total).expect("align"))
    );
    assert_eq!(
        first_leg(&fresh, &[(2 * GROUP, 0)], u64::MAX, GROUP)
            .await
            .expect("first leg"),
        Some(align_range(2 * GROUP, GROUP, total).expect("align"))
    );
    // A store already holding the cap's worth opens no first leg.
    let at_cap = fresh_store(root, total);
    preadmit(
        &at_cap,
        &plaintext,
        &outboard,
        &align_range(0, GROUP, total).expect("align"),
    )
    .await;
    assert_eq!(
        first_leg(&at_cap, &[(0, 0)], u64::MAX, GROUP)
            .await
            .expect("first leg"),
        None
    );
    let full = fresh_store(root, total);
    preadmit(
        &full,
        &plaintext,
        &outboard,
        &align_range(0, 0, total).expect("align"),
    )
    .await;
    assert_eq!(
        first_leg(&full, &[(0, 0)], u64::MAX, 0)
            .await
            .expect("first leg"),
        None
    );
}

/// Under a windowed pacer, `first_leg` bounded by the window is the range
/// the drive opens first: the first decision draws one window.
#[tokio::test]
async fn a_windowed_first_leg_is_the_range_the_drive_opens_first() {
    let total = 4 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let windowed = fresh_store(root, total);
    let want = first_leg(&windowed, &[(0, 0)], 2 * GROUP, 0)
        .await
        .expect("first leg")
        .expect("a gap remains");
    assert_eq!(want, align_range(0, 2 * GROUP, total).expect("align"));
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    let downstream = || super::DownstreamFrontier {
        served_paid: u64::MAX,
        serve_demand: 0,
    };
    drive(
        &windowed,
        &source,
        &crate::pacer::WindowPacer::new(2 * GROUP),
        &Arc::new(Mutex::new(healthy_ctx())),
        &ledger,
        root,
        0,
        0,
        None,
        None,
        Some(&downstream),
        None,
    )
    .await
    .expect("drive");
    assert_eq!(
        source.opened_ranges().first().copied(),
        Some((want.fetch_start(), want.fetch_len()))
    );
}

/// A primed pull of the first leg is adopted, so the drive opens nothing
/// itself (#2063).
#[tokio::test]
async fn a_primed_first_leg_is_adopted_not_reopened() {
    let total = 4 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let primed = PrimedSource::new(
        ScriptedSource::new(plaintext.clone())
            .expect("source")
            .paying(Arc::clone(&ledger)),
    );
    let range = align_range(0, 0, total).expect("align");
    let (header, reader) = primed
        .inner()
        .open(root, range.clone())
        .await
        .expect("priming open");
    primed.prime(root, range, header, reader, tokio::time::Instant::now());

    drive(
        &store,
        &primed,
        &BudgetPacer::new(),
        &Arc::new(Mutex::new(healthy_ctx())),
        &ledger,
        root,
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await
    .expect("drive");
    assert_eq!(
        primed.inner().opened_ranges(),
        vec![(0, total)],
        "only the priming open ever reached the source"
    );
    assert_eq!(
        store.read(0, 0).await.expect("read").as_ref(),
        plaintext.as_slice()
    );
}

/// A [`ScriptedSource`] that records, at each open, how many readers hold
/// its gate: the source's own receiver plus every reader not yet read or
/// dropped. A peer that reserves funds per open stream holds that many.
struct CountedOpens {
    inner: ScriptedSource,
    gate: tokio::sync::watch::Sender<bool>,
    live_at_open: Mutex<Vec<usize>>,
}

impl BlobSource for CountedOpens {
    type Reader = <ScriptedSource as BlobSource>::Reader;

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<std::sync::atomic::AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        self.inner.stop_at(reader, end, range, total_bytes);
    }

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        self.live_at_open
            .lock()
            .expect("lock")
            .push(self.gate.receiver_count());
        self.inner.open(hash, range)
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
}

/// A pull primed for the next open alone is closed before an open of another
/// range (one that starts elsewhere) reaches the wrapped source, so a peer that reserves funds per open
/// stream never holds it beside the leg that replaces it (#2633). A pull
/// primed with `prime` stays open beside that leg.
#[tokio::test]
async fn a_pull_primed_for_the_next_open_closes_before_another_range_opens() {
    let total = 4 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let whole = align_range(0, 0, total).expect("align");
    let window = align_range(GROUP, GROUP, total).expect("align");
    for next_only in [true, false] {
        let (gate, rx) = tokio::sync::watch::channel(true);
        let source = PrimedSource::new(CountedOpens {
            inner: ScriptedSource::new(plaintext.clone())
                .expect("source")
                .gated_on(rx),
            gate,
            live_at_open: Mutex::default(),
        });
        let (header, reader) = source
            .inner()
            .open(root, whole.clone())
            .await
            .expect("priming open");
        let at = tokio::time::Instant::now();
        if next_only {
            source.prime_next(root, whole.clone(), header, reader, at);
        } else {
            source.prime(root, whole.clone(), header, reader, at);
        }
        let _leg = source.open(root, window.clone()).await.expect("leg open");
        let live = source.inner().live_at_open.lock().expect("lock").clone();
        // The source's own receiver, and the primed reader when still open.
        let want = if next_only { 1 } else { 2 };
        assert_eq!(
            live.last().copied(),
            Some(want),
            "next_only={next_only}: readers live as the leg opened: {live:?}"
        );
    }
}

/// An open of another range goes to the wrapped source and leaves the
/// primed pull parked; `clear` drops it; a stale one is never adopted.
#[tokio::test(start_paused = true)]
async fn a_primed_pull_answers_only_its_own_fresh_range() {
    let total = 4 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let primed = PrimedSource::new(ScriptedSource::new(plaintext).expect("source"));
    let first = align_range(0, GROUP, total).expect("align");
    let other = align_range(GROUP, GROUP, total).expect("align");
    let prime = |range: AlignedRange| {
        let primed = &primed;
        async move {
            let (h, r) = primed
                .inner()
                .open(root, range.clone())
                .await
                .expect("open");
            primed.prime(root, range, h, r, tokio::time::Instant::now());
        }
    };

    prime(first.clone()).await;
    primed.open(root, other.clone()).await.expect("other range");
    assert_eq!(primed.inner().opened_ranges().len(), 2, "delegated");
    primed.open(root, first.clone()).await.expect("adopted");
    assert_eq!(
        primed.inner().opened_ranges().len(),
        2,
        "adopted, not opened"
    );

    prime(first.clone()).await;
    primed.clear();
    primed.open(root, first.clone()).await.expect("after clear");
    assert_eq!(
        primed.inner().opened_ranges().len(),
        4,
        "cleared, so opened"
    );

    prime(first.clone()).await;
    let foreign = primed.open([0xEE; 32], first.clone()).await;
    assert!(foreign.is_err(), "another hash is never adopted");
    primed.clear();

    prime(first.clone()).await;
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    primed.open(root, first.clone()).await.expect("stale");
    assert_eq!(primed.inner().opened_ranges().len(), 7, "stale, so opened");

    // The age runs from the pull's open, not from when it was parked: a pull
    // held past the bound before `prime` is stale on arrival.
    let opened_at = tokio::time::Instant::now();
    let (h, r) = primed
        .inner()
        .open(root, first.clone())
        .await
        .expect("open");
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    primed.prime(root, first.clone(), h, r, opened_at);
    primed.open(root, first).await.expect("stale on arrival");
    assert_eq!(
        primed.inner().opened_ranges().len(),
        9,
        "stale on arrival, so opened"
    );
}

#[tokio::test]
async fn interior_hold_leaves_two_gaps_and_pulls_only_them() {
    // Hold the middle group of a 4-group blob -> a prefix gap and a suffix gap.
    assert_drives_only_gaps(4 * GROUP, &[(GROUP, GROUP)], 2).await;
}

#[tokio::test]
async fn prefix_hold_leaves_one_suffix_gap() {
    // Hold the first two groups of a 4-group blob -> a single suffix gap.
    assert_drives_only_gaps(4 * GROUP, &[(0, 2 * GROUP)], 1).await;
}

#[tokio::test]
async fn disjoint_holds_leave_three_gaps() {
    // Hold groups 1 and 3 of a 5-group blob -> gaps [0], [2], [4].
    assert_drives_only_gaps(5 * GROUP, &[(GROUP, GROUP), (3 * GROUP, GROUP)], 3).await;
}

/// A resumed drive surfaces the already-present base on the progress bar
/// BEFORE the first chunk is delivered: the very first `on_progress` position
/// is the held prefix's content length (against the whole-blob total), not
/// `0` and not `base + first-chunk`. `fill_gap`'s per-gap reporter fires only
/// from inside `ingest_stream` once streaming begins, so without the
/// pre-stream emit a resumed blob's bar sits at `0` through the pre-fetch
/// window (discovery, pool open, pool resolve), then jumps to the resume
/// point on the first delivered chunk.
#[tokio::test]
async fn resume_base_is_reported_before_the_first_chunk() {
    let total = 4 * GROUP;
    let (root, plaintext, outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    // Hold the first two groups: the resume base is two groups of content.
    let held = align_range(0, 2 * GROUP, total).expect("align held");
    preadmit(&store, &plaintext, &outboard, &held).await;
    let base_present = ranges_content_len(&store.present_ranges().await.expect("present"), total);
    assert_eq!(base_present, 2 * GROUP, "scenario: two groups held");

    let samples: Arc<Mutex<Vec<(u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));
    let cb_samples = Arc::clone(&samples);
    let on_progress: Box<ProgressCallback> = Box::new(move |received, expected| {
        if let Ok(mut s) = cb_samples.lock() {
            s.push((received, expected));
        }
    });

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    drive(
        &store,
        &source,
        &pacer,
        &ctx,
        &ledger,
        root,
        0,
        0,
        Some(&on_progress),
        None,
        None,
        None,
    )
    .await
    .expect("drive resumes");

    let samples = samples.lock().expect("samples lock").clone();
    let first = *samples.first().expect("at least one progress sample");
    assert_eq!(
        first,
        (base_present, total),
        "the first reported position must be the resume base, emitted before \
         the first delivered chunk"
    );
    // And it never regresses and reaches the whole blob.
    let mut prev = 0u64;
    for (received, expected) in &samples {
        assert_eq!(*expected, total, "the total stays the whole-blob size");
        assert!(
            *received >= prev,
            "progress regressed: {received} after {prev}"
        );
        prev = *received;
    }
    assert_eq!(prev, total, "the final position reaches the whole blob");
}

#[tokio::test]
async fn fully_held_blob_opens_nothing() {
    let total = 3 * GROUP + 123;
    let (root, plaintext, outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let whole = align_range(0, 0, total).expect("align whole");
    preadmit(&store, &plaintext, &outboard, &whole).await;

    let source = ScriptedSource::new(plaintext.clone()).expect("source");
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));

    drive(
        &store, &source, &pacer, &ctx, &ledger, root, 0, 0, None, None, None, None,
    )
    .await
    .expect("drive fully-held blob");

    assert!(
        source.opened_ranges().is_empty(),
        "a fully-held blob opens nothing"
    );
    assert!(store.is_complete().await.expect("is_complete"));
    // A fully-held blob still finalizes (promotes) when driven whole.
    let got = store.read(0, 0).await.expect("read");
    assert_eq!(got.as_ref(), plaintext.as_slice());
}

#[tokio::test]
async fn ragged_tail_blob_drives_whole() {
    // A blob whose final group is partial: the single gap runs to total_bytes,
    // and the driver opens exactly it.
    assert_drives_only_gaps(2 * GROUP + 777, &[], 1).await;
}

#[tokio::test]
async fn mid_gap_fault_resumes_at_the_checkpoint_not_the_whole_gap() {
    // A blob large enough to cross a 4 MiB ingest checkpoint before a scripted
    // fault lands. The first `drive` opens the whole gap and faults mid-stream
    // (a generic stall is terminal within one drive — exactly the CLI loop's
    // behaviour); the store durably checkpoints the received prefix. A SECOND
    // `drive` (the resume: a new invocation, another peer) re-opens ONLY the
    // un-checkpointed tail, never re-pulling — and never re-paying for — the
    // checkpointed prefix.
    let total: u64 = 8 * 1024 * 1024;
    let plaintext = {
        let mut v = vec![0u8; total as usize];
        let mut x: u32 = 0x1234_5678;
        for b in &mut v {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            *b = x.to_le_bytes()[0];
        }
        v
    };

    // Fault after 5 MiB of wire on any range longer than that. The whole-blob
    // open (> 5 MiB of wire) faults; the tail re-open (the checkpointed ~4 MiB
    // is already held, so < 5 MiB of wire remains) is under the threshold and
    // completes. One source instance across both drives, so `opened_ranges`
    // records both opens.
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .with_fault_after(5 * 1024 * 1024, || {
            anyhow::anyhow!("scripted mid-gap stall")
        })
        .paying(Arc::clone(&ledger));
    let root = source.root();
    let store = fresh_store(root, total);

    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    // Drive #1: faults mid-gap and returns the terminal stall, but checkpoints
    // a durable prefix into the store first.
    let err = drive(
        &store, &source, &pacer, &ctx, &ledger, root, 0, 0, None, None, None, None,
    )
    .await
    .expect_err("the mid-gap stall surfaces as a terminal error");
    assert!(
        format!("{err:#}").contains("scripted mid-gap stall"),
        "the parked fault must be the terminal error: {err:#}"
    );
    assert!(
        !store.is_complete().await.expect("is_complete"),
        "blob not yet complete"
    );

    // Drive #2: resume. Only the un-checkpointed tail is still missing.
    drive(
        &store, &source, &pacer, &ctx, &ledger, root, 0, 0, None, None, None, None,
    )
    .await
    .expect("resume completes the blob");

    let opened = source.opened_ranges();
    assert_eq!(
        opened.len(),
        2,
        "one faulting open + one tail re-open: {opened:?}"
    );
    // First open: the whole blob.
    assert_eq!(opened[0], (0, total));
    // Second open: a tail strictly inside the blob, starting past 0 and
    // spanning fewer bytes than the whole gap (the checkpointed prefix was
    // NOT re-pulled, hence never re-paid).
    let (tail_start, tail_len) = opened[1];
    assert!(
        tail_start > 0,
        "the re-open must skip the checkpointed prefix, got start {tail_start}"
    );
    assert!(
        tail_len < total,
        "the re-open must not re-pull the whole gap, got len {tail_len}"
    );
    assert_eq!(
        tail_start + tail_len,
        total,
        "the re-open must run to the blob end"
    );

    assert!(store.is_complete().await.expect("is_complete"));
    let got = store.read(0, 0).await.expect("read");
    assert_eq!(
        got.as_ref(),
        plaintext.as_slice(),
        "byte-exact after resume"
    );
}

#[tokio::test]
async fn partial_request_pulls_only_its_gap_and_leaves_partial() {
    // R is one interior group of a 4-group blob; nothing held. The driver
    // fills exactly that group and, because the rest of the blob is still
    // missing, does NOT finalize.
    let total = 4 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    drive(
        &store, &source, &pacer, &ctx, &ledger, root, GROUP, GROUP, None, None, None, None,
    )
    .await
    .expect("drive interior range");

    assert_eq!(source.opened_ranges(), vec![(GROUP, GROUP)]);
    assert!(
        !store.is_complete().await.expect("is_complete"),
        "blob still partial"
    );
    // The requested range is readable and byte-exact.
    let got = store
        .read(GROUP, GROUP)
        .await
        .expect("read requested range");
    assert_eq!(
        got.as_ref(),
        &plaintext[GROUP as usize..2 * GROUP as usize],
        "the requested range is byte-exact"
    );
}

/// The reader [`FailFirstOpen`] hands out: on the first open, a fault
/// parked from the very first byte (so the store checkpoints NOTHING and a
/// retry re-covers the whole range); on every later open, the real
/// [`ScriptedSource`] reader.
enum MaybeFaultReader {
    Fault(Option<anyhow::Error>),
    Real(<ScriptedSource as BlobSource>::Reader),
}

impl iroh_io::AsyncStreamReader for MaybeFaultReader {
    async fn read_bytes(&mut self, len: usize) -> std::io::Result<Bytes> {
        match self {
            Self::Fault(_) => Ok(Bytes::new()),
            Self::Real(r) => r.read_bytes(len).await,
        }
    }

    async fn read<const L: usize>(&mut self) -> std::io::Result<[u8; L]> {
        match self {
            Self::Fault(_) => Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "scripted immediate fault",
            )),
            Self::Real(r) => r.read().await,
        }
    }
}

impl crate::sink::StashedFault for MaybeFaultReader {
    fn take_fault(&mut self) -> Option<anyhow::Error> {
        match self {
            Self::Fault(f) => f.take(),
            Self::Real(r) => r.take_fault(),
        }
    }
}

/// A [`BlobSource`] wrapper that fails its FIRST open with a scripted
/// upstream `SpendingCapExhausted` voucher rejection (the shape a mid-fetch
/// funding rejection takes) and delegates every later open to the inner
/// [`ScriptedSource`].
struct FailFirstOpen {
    inner: ScriptedSource,
    opens: std::sync::atomic::AtomicUsize,
}

impl BlobSource for FailFirstOpen {
    type Reader = MaybeFaultReader;

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<std::sync::atomic::AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        if let MaybeFaultReader::Real(r) = reader {
            self.inner.stop_at(r, end, range, total_bytes);
        }
    }

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        let n = self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if n == 0 {
                // A real header (so the driver prices `next_voucher_cost`),
                // but the reader immediately parks a genuine-exhaustion
                // fault instead of yielding any wire bytes.
                let header = UpstreamPullHeader {
                    total_bytes: self.inner.total_bytes(),
                    size_proof: None,
                    rate_per_mb: 1,
                    interval_bytes: 1024 * 1024,
                    origin_attestation: None,
                };
                let fault = UpstreamVoucherRejected {
                    reason: VoucherRejectReason::SpendingCapExhausted,
                    bundle: None,
                };
                return Ok((
                    header,
                    MaybeFaultReader::Fault(Some(anyhow::Error::new(fault))),
                ));
            }
            let (header, reader) = self.inner.open(hash, range).await?;
            Ok((header, MaybeFaultReader::Real(reader)))
        })
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move {
            match reader {
                MaybeFaultReader::Fault(_) => Ok(VoucherProgress::default()),
                MaybeFaultReader::Real(r) => self.inner.finish(r).await,
            }
        })
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move {
            match reader {
                MaybeFaultReader::Fault(_) => Ok(VoucherProgress::default()),
                MaybeFaultReader::Real(r) => self.inner.stop(r).await,
            }
        })
    }
}

/// A source whose first opens park the queued faults, one per open — the rest
/// delegate to `inner`. Counts every open.
struct FaultingOpens {
    inner: ScriptedSource,
    faults: std::sync::Mutex<std::collections::VecDeque<anyhow::Error>>,
    opens: Arc<std::sync::atomic::AtomicUsize>,
}

impl FaultingOpens {
    fn new(inner: ScriptedSource, faults: Vec<anyhow::Error>) -> Self {
        Self {
            inner,
            faults: std::sync::Mutex::new(faults.into()),
            opens: Arc::default(),
        }
    }
}

impl BlobSource for FaultingOpens {
    type Reader = MaybeFaultReader;

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<std::sync::atomic::AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        if let MaybeFaultReader::Real(r) = reader {
            self.inner.stop_at(r, end, range, total_bytes);
        }
    }

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let fault = self.faults.lock().ok().and_then(|mut f| f.pop_front());
        Box::pin(async move {
            if let Some(fault) = fault {
                let header = UpstreamPullHeader {
                    total_bytes: self.inner.total_bytes(),
                    size_proof: None,
                    rate_per_mb: 1,
                    interval_bytes: 1024 * 1024,
                    origin_attestation: None,
                };
                return Ok((header, MaybeFaultReader::Fault(Some(fault))));
            }
            let (header, reader) = self.inner.open(hash, range).await?;
            Ok((header, MaybeFaultReader::Real(reader)))
        })
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move {
            match reader {
                MaybeFaultReader::Fault(_) => Ok(VoucherProgress::default()),
                MaybeFaultReader::Real(r) => self.inner.finish(r).await,
            }
        })
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move {
            match reader {
                MaybeFaultReader::Fault(_) => Ok(VoucherProgress::default()),
                MaybeFaultReader::Real(r) => self.inner.stop(r).await,
            }
        })
    }
}

/// An `Underpaid` rejection carrying the node's `watermark` amount, signed by
/// `ctx`'s own key.
fn underpaid(ctx: &PoolContext, watermark: u64) -> anyhow::Error {
    rejected_with_bundle(VoucherRejectReason::Underpaid, ctx, watermark)
}

/// A `reason` rejection carrying the node's watermark `amount`,
/// signed by `ctx`'s own key.
fn rejected_with_bundle(
    reason: VoucherRejectReason,
    ctx: &PoolContext,
    amount: u64,
) -> anyhow::Error {
    let signed = decdn_incentive::Voucher {
        pool_id: ctx.pool_id,
        signer: ctx.client_signer.address(),
        provider: ctx.provider,
        amount: U256::from(amount),
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    }
    .sign(&ctx.client_signer, &ctx.voucher_domain)
    .expect("sign the node's watermark");
    anyhow::Error::new(UpstreamVoucherRejected {
        reason,
        bundle: Some(decdn_protocol::client::WatermarkBundle {
            amount,
            chain_root: [0u8; 32],
            verified_index: 0,
            tip: [0u8; 32],
            chunk_price: 0,
            last_signature: signed.signature.as_bytes().to_vec(),
        }),
    })
}

/// A ledger AHEAD of the node: it committed vouchers the node refused.
fn ledger_ahead_of_the_node() -> Arc<PoolLedger> {
    Arc::new(PoolLedger::new(Cumulative {
        bytes: U256::from(9_000u64),
        amount: U256::from(90u64),
    }))
}

/// Drive a two-group blob through `faults` then the scripted source, paying on
/// `ledger`. Returns the drive result, the store and the open count.
async fn drive_through_faults(
    ctx: PoolContext,
    ledger: &Arc<PoolLedger>,
    faults: impl FnOnce(&PoolContext) -> Vec<anyhow::Error>,
) -> (anyhow::Result<()>, ClientRangedStore, usize) {
    let total = 2 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let inner = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(ledger));
    let root = inner.root();
    let source = FaultingOpens::new(inner, faults(&ctx));
    let result = drive(
        &store,
        &source,
        &BudgetPacer::new(),
        &Arc::new(Mutex::new(ctx)),
        ledger,
        root,
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await;
    let opens = source.opens.load(std::sync::atomic::Ordering::SeqCst);
    (result, store, opens)
}

/// An `Underpaid` whose bundle is behind the ledger retries the leg from the
/// ledger as it is, and the fetch completes.
#[tokio::test]
async fn an_underpaid_behind_the_ledger_retries_and_the_fetch_completes() {
    let ledger = ledger_ahead_of_the_node();
    let (result, store, opens) = drive_through_faults(healthy_ctx(), &ledger, |ctx| {
        vec![underpaid(ctx, 60), underpaid(ctx, 55)]
    })
    .await;
    result.expect("the lane completes the fetch");

    assert!(store.is_complete().await.expect("is_complete"));
    assert_eq!(opens, 3, "both faulted opens plus the healthy one");
    let committed = ledger.committed();
    assert!(
        committed.amount > U256::from(90u64),
        "the ledger never moves down: {committed:?}"
    );
}

/// A lane that trails the node draws an `Underpaid` whose bundle, signed by our
/// own key, is ahead of it. The driver reseeds the ledger to it and completes
/// the fetch.
#[tokio::test]
async fn an_underpaid_ahead_of_the_ledger_reseeds_and_the_fetch_completes() {
    let ledger = ledger_ahead_of_the_node();
    let (result, store, opens) =
        drive_through_faults(healthy_ctx(), &ledger, |ctx| vec![underpaid(ctx, 120)]).await;
    result.expect("the reseeded lane completes the fetch");

    assert!(store.is_complete().await.expect("is_complete"));
    assert_eq!(opens, 2, "the faulted open plus the healthy one");
    assert!(ledger.committed().amount > U256::from(120u64));
}

/// An `AmountRegression` with no bundle: the node states a watermark and holds
/// no voucher to prove it.
fn unproven() -> anyhow::Error {
    anyhow::Error::new(UpstreamVoucherRejected {
        reason: VoucherRejectReason::AmountRegression,
        bundle: None,
    })
}

/// A buyer context whose chain read answers `paid` (`None` fails it), and the
/// count of its reads.
fn ctx_over_chain(paid: Option<u64>) -> (PoolContext, Arc<std::sync::atomic::AtomicUsize>) {
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    let reader = crate::PaidReader::from_fn(move |_lane| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async move {
            paid.map(U256::from)
                .ok_or_else(|| anyhow::anyhow!("transient rpc fault"))
        }
    });
    (healthy_ctx().with_paid_reader(reader), reads)
}

/// What one fetch of [`drive_through_faults`] pays, on a fresh ledger with no
/// rejection.
async fn undisturbed_cost() -> U256 {
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let (ctx, reads) = ctx_over_chain(Some(1_000));
    let (result, ..) = drive_through_faults(ctx, &ledger, |_| Vec::new()).await;
    result.expect("an undisturbed fetch completes");
    assert_eq!(
        reads.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a first payment reads nothing from the chain"
    );
    ledger.committed().amount
}

/// A node that holds no voucher of the lane rejects a payer that starts at zero,
/// and proves nothing. The payer reads the chain once, resumes at what the chain
/// paid, and pays what the fetch costs on top of it.
#[tokio::test]
async fn an_unproven_rejection_the_chain_backs_resumes_at_the_paid_amount() {
    let cost = undisturbed_cost().await;
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let (ctx, reads) = ctx_over_chain(Some(1_000));
    let (result, store, opens) = drive_through_faults(ctx, &ledger, |_| vec![unproven()]).await;
    result.expect("the lane resumes and completes the fetch");

    assert!(store.is_complete().await.expect("is_complete"));
    assert_eq!(opens, 2, "the rejected open plus the healthy one");
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(ledger.committed().amount, U256::from(1_000u64) + cost);
}

/// A rejection that carries the payer's own signature heals from it. The chain,
/// which would state another amount, is not asked.
#[tokio::test]
async fn a_signed_rejection_heals_with_no_chain_read() {
    let cost = undisturbed_cost().await;
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let (ctx, reads) = ctx_over_chain(Some(1_000));
    let (result, ..) = drive_through_faults(ctx, &ledger, |ctx| {
        vec![rejected_with_bundle(
            VoucherRejectReason::AmountRegression,
            ctx,
            1_200,
        )]
    })
    .await;
    result.expect("the lane heals from its own signature");
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(ledger.committed().amount, U256::from(1_200u64) + cost);
}

/// A claim the chain does not back moves no ledger and ends the drive at this
/// source, as a rejection no heal takes does. So does one from a payer that
/// cannot ask the chain.
#[tokio::test]
async fn an_unproven_rejection_the_chain_does_not_back_fails_its_source() {
    let (below, below_reads) = ctx_over_chain(Some(0));
    let (equal, equal_reads) = ctx_over_chain(Some(90));
    let none = Arc::new(std::sync::atomic::AtomicUsize::new(1));
    for (name, ctx, reads) in [
        ("the chain paid nothing", below, below_reads),
        ("the chain paid what the ledger holds", equal, equal_reads),
        ("no chain access", healthy_ctx(), none),
    ] {
        let ledger = ledger_ahead_of_the_node();
        let before = ledger.committed();
        let (result, _store, opens) =
            drive_through_faults(ctx, &ledger, |_| vec![unproven()]).await;
        let err = result.expect_err(name);
        assert!(
            crate::fault::declining_rejection(&err).is_some(),
            "{name}: acts as Declined: {err:#}"
        );
        assert_eq!(crate::classify(&err), crate::Fault::Source, "{name}");
        assert_eq!(opens, 1, "{name}: no retry");
        assert_eq!(ledger.committed(), before, "{name}: the ledger is unmoved");
        assert_eq!(
            reads.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "{name}: one read"
        );
    }
}

/// A read that fails says nothing about the node. The ledger does not move, and
/// the fault is this side's: the source cools and is not blamed, its lane is not
/// dead, and it does not act as `Declined`, so the fetch can ask it again. A
/// later drive reads the chain again and resumes.
#[tokio::test]
async fn a_failed_chain_read_is_held_against_no_source() {
    use std::sync::atomic::Ordering::SeqCst;

    let ledger = ledger_ahead_of_the_node();
    let before = ledger.committed();
    let (ctx, reads) = ctx_over_chain(None);
    let (result, _store, opens) = drive_through_faults(ctx, &ledger, |_| vec![unproven()]).await;
    let err = result.expect_err("nothing settles the claim");
    assert_eq!((opens, reads.load(SeqCst)), (1, 1), "no retry on one read");
    assert_eq!(ledger.committed(), before, "the ledger is unmoved");
    let verdict = crate::verdict(&err);
    assert_eq!(verdict.fault, crate::Fault::Source, "{err:#}");
    assert_eq!(verdict.cause, crate::Cause::ChainRead, "{err:#}");
    assert!(crate::fault::declining_rejection(&err).is_none(), "{err:#}");

    let (ctx, reads) = ctx_over_chain(Some(1_000));
    let (result, ..) = drive_through_faults(ctx, &ledger, |_| vec![unproven()]).await;
    result.expect("the next drive resumes the lane");
    assert_eq!(reads.load(SeqCst), 1);
    assert!(ledger.committed().amount > U256::from(1_000u64));
}

/// The chain answers for one claim only, an `AmountRegression` with no bundle.
/// Any other rejection with no bundle, and a bundle another key signed, end the
/// drive with no read, though the chain would show a payment.
#[tokio::test]
async fn only_an_unproven_amount_regression_reads_the_chain() {
    type Fault = fn(&PoolContext) -> anyhow::Error;
    let cases: [(&str, Fault); 2] = [
        ("underpaid without a bundle", |_| {
            anyhow::Error::new(UpstreamVoucherRejected {
                reason: VoucherRejectReason::Underpaid,
                bundle: None,
            })
        }),
        ("a bundle another key signed", |_| {
            rejected_with_bundle(VoucherRejectReason::AmountRegression, &healthy_ctx(), 1_200)
        }),
    ];
    for (name, fault) in cases {
        let ledger = ledger_ahead_of_the_node();
        let before = ledger.committed();
        let (ctx, reads) = ctx_over_chain(Some(1_000));
        let (result, _store, opens) =
            drive_through_faults(ctx, &ledger, |ctx| vec![fault(ctx)]).await;
        let err = result.expect_err(name);
        assert!(
            crate::fault::declining_rejection(&err).is_some(),
            "{name}: acts as Declined: {err:#}"
        );
        assert_eq!(opens, 1, "{name}: no retry");
        assert_eq!(ledger.committed(), before, "{name}: the ledger is unmoved");
        assert_eq!(
            reads.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "{name}: no read"
        );
    }
}

/// A leg that joins a live chain states the signed anchor again, and not the
/// reveals on top of it. So a node that lost its record rejects it at any paid
/// amount above the anchor, though the lane claims more. One heal folds the lane
/// and retires the chain, and the retry pays on a new root. An unconfirmed
/// voucher changes none of it.
#[tokio::test]
async fn a_live_chain_resumes_on_a_new_root_when_the_node_starts_at_the_paid_amount() {
    const RATE: u64 = 100;
    for armed in [false, true] {
        for past_anchor in [1, 200, 400, 450, 500, 501, 10_000] {
            let case = format!("armed {armed}, {past_anchor} past the anchor");
            let ledger = ledger_ahead_of_the_node();
            ledger
                .issue(0, RATE, crate::EpochAction::Open, |_n, _c| async { Ok(()) })
                .await
                .expect("open a chain");
            let root = ledger.chain_root();
            for _ in 0..4 {
                ledger
                    .meter(root, |_r| async { Ok(()) })
                    .await
                    .expect("release a reveal");
            }
            if armed {
                ledger
                    .issue(
                        decdn_protocol::client::CHUNK_BYTES,
                        RATE,
                        crate::EpochAction::Keep,
                        |_n, _c| async { anyhow::bail!("send lost") },
                    )
                    .await
                    .expect_err("the send does not confirm");
            }
            let before = ledger.committed().amount;
            let paid = 90 + past_anchor;
            let (ctx, reads) = ctx_over_chain(Some(paid));
            let (result, store, opens) =
                drive_through_faults(ctx, &ledger, |_| vec![unproven()]).await;
            result.expect(&case);

            assert!(store.is_complete().await.expect("is_complete"), "{case}");
            assert_eq!(opens, 2, "{case}: one heal is enough");
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1, "{case}");
            assert_ne!(ledger.chain_root(), root, "{case}: the chain is retired");
            assert!(
                ledger.committed().amount > before.max(U256::from(paid)),
                "{case}: the lane pays on top of both amounts"
            );
        }
    }
}

/// A node that still rejects the lane at the paid amount claims more than the
/// chain shows. The payer asks once more, and stops at the amount it knows.
#[tokio::test]
async fn a_repeated_unproven_rejection_never_raises_the_lane_past_the_chain() {
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let (ctx, reads) = ctx_over_chain(Some(1_000));
    let (result, _store, opens) =
        drive_through_faults(ctx, &ledger, |_| (0..8).map(|_| unproven()).collect()).await;
    let err = result.expect_err("the node never takes the lane");
    assert!(crate::fault::declining_rejection(&err).is_some(), "{err:#}");
    assert_eq!(opens, 2);
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(ledger.committed().amount, U256::from(1_000u64));
}

/// Two legs on one lane that take the same unproven rejection share one chain
/// read, and both resume.
#[tokio::test]
async fn legs_that_share_a_lane_share_the_chain_read() {
    use std::sync::atomic::Ordering::SeqCst;

    let cost = undisturbed_cost().await;
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (both, counted) = (Arc::clone(&opens), Arc::clone(&reads));
    // The read ends once both legs are open, so neither opens after the heal.
    let reader = crate::PaidReader::from_fn(move |_lane| {
        counted.fetch_add(1, SeqCst);
        let both = Arc::clone(&both);
        async move {
            while both.load(SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
            Ok(U256::from(1_000u64))
        }
    });
    let leg = || async {
        let ctx = healthy_ctx().with_paid_reader(reader.clone());
        let total = 2 * GROUP;
        let (root, plaintext, _outboard) = synth_blob(total as usize);
        let store = fresh_store(root, total);
        let inner = ScriptedSource::new(plaintext)
            .expect("source")
            .paying(Arc::clone(&ledger));
        let root = inner.root();
        let mut source = FaultingOpens::new(inner, vec![unproven()]);
        source.opens = Arc::clone(&opens);
        drive(
            &store,
            &source,
            &BudgetPacer::new(),
            &Arc::new(Mutex::new(ctx)),
            &ledger,
            root,
            0,
            0,
            None,
            None,
            None,
            None,
        )
        .await
    };
    let (a, b) = tokio::join!(leg(), leg());
    a.expect("the first leg resumes");
    b.expect("the second leg resumes");
    assert_eq!(reads.load(SeqCst), 1, "the legs share the read");
    assert_eq!(
        ledger.committed().amount,
        U256::from(1_000u64) + cost + cost
    );
}

/// Retrying stale `Underpaid` rejections is bounded by `MAX_RESUME_ATTEMPTS`:
/// the driver gives up with the rejection itself rather than spinning. Each
/// rejection healed the ledger, so the last one carries [`crate::HealExhausted`]
/// and cools only this source.
#[tokio::test]
async fn repeated_underpaid_rejections_are_bounded() {
    let ledger = ledger_ahead_of_the_node();
    let (result, _store, opens) = drive_through_faults(healthy_ctx(), &ledger, |ctx| {
        (0..8).map(|_| underpaid(ctx, 60)).collect()
    })
    .await;
    let err = result.expect_err("an endless stream of rejections must end the fetch");
    assert!(
        err.downcast_ref::<UpstreamVoucherRejected>()
            .is_some_and(|r| r.reason == VoucherRejectReason::Underpaid),
        "the terminal error is the rejection itself: {err:#}"
    );
    assert!(
        err.downcast_ref::<crate::HealExhausted>().is_some(),
        "a healed rejection past the budget carries the marker: {err:#}"
    );
    assert_eq!(crate::classify(&err), crate::Fault::Source);
    let budget = usize::try_from(crate::MAX_RESUME_ATTEMPTS).unwrap_or(usize::MAX);
    assert_eq!(
        opens,
        budget + 1,
        "one open per resume attempt, plus the first"
    );
}

/// Repeated `AmountRegression` rejections are bounded by
/// `MAX_RESUME_ATTEMPTS`. The first bundle reseeds the ledger and the rest
/// are stale, so every one healed it: the last one carries
/// [`crate::HealExhausted`] and cools only this source.
#[tokio::test]
async fn repeated_amount_regression_rejections_are_bounded_and_scoped() {
    let ledger = ledger_ahead_of_the_node();
    let (result, _store, opens) = drive_through_faults(healthy_ctx(), &ledger, |ctx| {
        (0..8)
            .map(|_| rejected_with_bundle(VoucherRejectReason::AmountRegression, ctx, 120))
            .collect()
    })
    .await;
    let err = result.expect_err("an endless stream of rejections must end the fetch");
    assert!(
        err.downcast_ref::<UpstreamVoucherRejected>()
            .is_some_and(|r| r.reason == VoucherRejectReason::AmountRegression),
        "the terminal error is the rejection itself: {err:#}"
    );
    assert!(
        err.downcast_ref::<crate::HealExhausted>().is_some(),
        "a healed rejection past the budget carries the marker: {err:#}"
    );
    assert_eq!(crate::classify(&err), crate::Fault::Source);
    assert_eq!(
        ledger.committed().amount,
        U256::from(120u64),
        "only the first bundle reseeded"
    );
    let budget = usize::try_from(crate::MAX_RESUME_ATTEMPTS).unwrap_or(usize::MAX);
    assert_eq!(
        opens,
        budget + 1,
        "one open per resume attempt, plus the first"
    );
}

/// A spending-cap rejection whose bundle keeps reseeding the ledger is
/// healed within the resume budget, and past it ends the drive bare: it is
/// not a lane-watermark fault, so it never carries the heal marker, and it
/// acts as `Unfunded` from its source.
#[tokio::test]
async fn a_non_lane_rejection_past_the_budget_is_never_scoped_to_the_source() {
    let reason = VoucherRejectReason::SpendingCapExhausted;
    let ledger = ledger_ahead_of_the_node();
    let (result, _store, opens) = drive_through_faults(healthy_ctx(), &ledger, |ctx| {
        (0..8u64)
            .map(|i| {
                let mut err = underpaid(ctx, 100_000 + i * 1_000);
                if let Some(rejected) = err.downcast_mut::<UpstreamVoucherRejected>() {
                    rejected.reason = reason;
                }
                err
            })
            .collect()
    })
    .await;
    let err = result.expect_err("an endless stream of rejections must end the fetch");
    assert!(
        err.downcast_ref::<UpstreamVoucherRejected>()
            .is_some_and(|r| r.reason == reason),
        "{reason:?}: the terminal error is the rejection itself: {err:#}"
    );
    assert!(
        err.downcast_ref::<crate::HealExhausted>().is_none(),
        "{reason:?}: never carries the marker: {err:#}"
    );
    assert_eq!(
        crate::classify(&err),
        crate::Fault::Unaffordable,
        "{reason:?}"
    );
    let budget = usize::try_from(crate::MAX_RESUME_ATTEMPTS).unwrap_or(usize::MAX);
    assert_eq!(
        opens,
        budget + 1,
        "{reason:?}: one open per resume attempt, plus the first"
    );
}

/// A voucher rejection that no heal takes ends the drive on the first open
/// and acts as `Declined` from its source (ADR 005): an `Underpaid` with no
/// bundle has no watermark to heal from, and nor has an `AmountRegression` with
/// no chain to ask.
#[tokio::test]
async fn a_rejection_no_heal_takes_declines_its_source() {
    fn bare(reason: VoucherRejectReason) -> anyhow::Error {
        anyhow::Error::new(UpstreamVoucherRejected {
            reason,
            bundle: None,
        })
    }
    for (name, reason) in [
        ("underpaid without a bundle", VoucherRejectReason::Underpaid),
        (
            "amount regression without a bundle",
            VoucherRejectReason::AmountRegression,
        ),
    ] {
        let ledger = ledger_ahead_of_the_node();
        let (result, _store, opens) =
            drive_through_faults(healthy_ctx(), &ledger, |_ctx| vec![bare(reason)]).await;
        let err = result.expect_err(name);
        assert!(
            err.downcast_ref::<UpstreamVoucherRejected>().is_some(),
            "{name}: the terminal error is the rejection: {err:#}"
        );
        assert!(
            err.downcast_ref::<crate::HealExhausted>().is_none(),
            "{name}: no heal took the rejection: {err:#}"
        );
        assert_eq!(
            crate::classify(&err),
            crate::Fault::Source,
            "{name}: the source declines this fetch"
        );
        assert!(
            crate::fault::declining_rejection(&err).is_some(),
            "{name}: acts as Declined"
        );
        assert_eq!(opens, 1, "{name}: no retry");
    }
}

/// A lane never adds funds: a mid-stream `SpendingCapExhausted` on an
/// under-deposited lane ends the lane with the rejection, which the acquire
/// loop prices out at the current deposit. No re-open, no top-up.
#[tokio::test(start_paused = true)]
async fn a_mid_stream_funding_rejection_ends_the_lane_without_a_top_up() {
    let total = 2 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let inner = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(&ledger));
    let root = inner.root();
    let source = FailFirstOpen {
        inner,
        opens: std::sync::atomic::AtomicUsize::new(0),
    };

    let mut ctx = healthy_ctx();
    ctx.deposit = U256::ZERO;
    let ctx = Arc::new(Mutex::new(ctx));

    let err = drive(
        &store,
        &source,
        &BudgetPacer::new(),
        &ctx,
        &ledger,
        root,
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await
    .expect_err("a funding rejection ends the lane");

    assert_eq!(crate::classify(&err), crate::Fault::Unaffordable, "{err:#}");
    assert_eq!(
        source.opens.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "no re-open inside the lane"
    );
    assert!(!store.is_complete().await.expect("is_complete"));
}

/// A deposit that cannot cover the next voucher refuses the next leg with
/// [`PoolExhausted`] instead of funding it: one leg lands, the next pass
/// finds the deposit spent, and the lane ends priced out.
#[tokio::test(start_paused = true)]
async fn a_lane_short_of_the_next_voucher_refuses_with_pool_exhausted() {
    let total = 3 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(&ledger));
    let root = source.root();

    // One group per leg: a window pacer with the downstream always paid up.
    let pacer = crate::pacer::WindowPacer::new(GROUP);
    let downstream = || super::DownstreamFrontier {
        served_paid: u64::MAX,
        serve_demand: 0,
    };
    let mut ctx = healthy_ctx();
    ctx.deposit = U256::from(1u64);
    let ctx = Arc::new(Mutex::new(ctx));

    let err = drive(
        &store,
        &source,
        &pacer,
        &ctx,
        &ledger,
        root,
        0,
        0,
        None,
        None,
        Some(&downstream),
        None,
    )
    .await
    .expect_err("a spent deposit refuses the next leg");

    assert!(err.downcast_ref::<PoolExhausted>().is_some(), "{err:#}");
    assert_eq!(crate::classify(&err), crate::Fault::Unaffordable);
    assert_eq!(source.opened_ranges().len(), 1, "one leg, then the refusal");
    assert!(!store.is_complete().await.expect("is_complete"));
}

/// A [`BlobSource`] that refuses its FIRST open with an owner-only
/// [`StreamError::Unfunded`] (ADR 003 §Pool solvency): the serving node's
/// floor `M` beyond the buyer's estimate, and
/// serves every later open from the inner [`ScriptedSource`]. The refusal
/// arrives at the open (the node signed `ok: false`, so there is no header and
/// no reader), exactly as a real one does.
struct RefuseFirstOpenShortDeposit {
    inner: ScriptedSource,
    opens: std::sync::atomic::AtomicUsize,
    /// How many opens, from the first, it refuses.
    refusals: usize,
}

impl BlobSource for RefuseFirstOpenShortDeposit {
    type Reader = <ScriptedSource as BlobSource>::Reader;

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<std::sync::atomic::AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        self.inner.stop_at(reader, end, range, total_bytes);
    }

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        let n = self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if n < self.refusals {
                // A real open-stage refusal: the node signs `StreamResponse
                // { ok: false }` with the delivery-side `Unfunded` in
                // the trailing ext, exactly the shape `open_progressive_pull`
                // builds via the crate-private `UpstreamRefused::open`. Built here
                // (rather than `mid_stream`) so the refusal carries open-stage
                // evidence, as a real one does.
                let body = StreamResponseBody {
                    hash,
                    ok: false,
                    rate_per_mb: 1,
                    timestamp_us: 0,
                };
                // `open` retains the response as-is without re-validating the
                // signature, so an EOA-length (65-byte) placeholder signature is
                // enough: this test exercises the refusal's routing, not
                // signature verification.
                let resp = StreamResponse {
                    body,
                    operator_sig: vec![0u8; 65],
                };
                let ext = StreamResponseExt::refused(StreamError::Unfunded, Coverage::empty());
                return Err(UpstreamRefused::open(resp, &ext));
            }
            self.inner.open(hash, range).await
        })
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move { self.inner.finish(reader).await })
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.stop(reader)
    }
}

/// An open-stage `Unfunded` refusal on an affordable deposit (the node's
/// private floor `M` above what the buyer holds) ends the lane as
/// unaffordable at once: the refusal scopes to that node, and only the
/// acquire loop's funding recovery step may add funds.
#[tokio::test(start_paused = true)]
async fn an_unfunded_open_refusal_ends_the_lane_as_unaffordable() {
    let total = 2 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let inner = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(&ledger));
    let root = inner.root();
    let source = RefuseFirstOpenShortDeposit {
        inner,
        opens: std::sync::atomic::AtomicUsize::new(0),
        refusals: 1,
    };

    let mut ctx = healthy_ctx();
    ctx.deposit = U256::from(1_000u64);
    let ctx = Arc::new(Mutex::new(ctx));

    let err = drive(
        &store,
        &source,
        &BudgetPacer::new(),
        &ctx,
        &ledger,
        root,
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await
    .expect_err("an Unfunded refusal ends the lane");

    assert_eq!(crate::classify(&err), crate::Fault::Unaffordable, "{err:#}");
    assert_eq!(
        source.opens.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "no re-open inside the lane"
    );
}

/// A [`Pacer`] stub for the `up_to_bytes` clamp test: `Draw { up_to_bytes }`
/// on its first call, `Done` on every call after — so a driver that ignores
/// the clamp and drains the whole gap in one open would still only see ONE
/// open, while a driver that honors it opens exactly `up_to_bytes` and then
/// (correctly) stops early, leaving the rest of the gap unfilled.
struct OnceDrawThenDone {
    up_to_bytes: u64,
    drawn: std::sync::atomic::AtomicBool,
}

impl crate::pacer::Pacer for OnceDrawThenDone {
    fn decide(&self, _state: &PaceState) -> PaceDecision {
        if self.drawn.swap(true, std::sync::atomic::Ordering::SeqCst) {
            PaceDecision::Done
        } else {
            PaceDecision::Draw {
                up_to_bytes: self.up_to_bytes,
            }
        }
    }
}

#[tokio::test]
async fn draw_clamps_the_open_to_up_to_bytes() {
    // A single 4-group gap; the pacer authorizes only ONE group's worth. The
    // driver must open exactly GROUP bytes, not the whole 4*GROUP gap — this
    // is the up_to_bytes clamp.
    let total = 4 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    let pacer = OnceDrawThenDone {
        up_to_bytes: GROUP,
        drawn: std::sync::atomic::AtomicBool::new(false),
    };
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    drive(
        &store, &source, &pacer, &ctx, &ledger, root, 0, 0, None, None, None, None,
    )
    .await
    .expect("drive stops cleanly once the stub pacer says Done");

    assert_eq!(
        source.opened_ranges(),
        vec![(0, GROUP)],
        "the driver must clamp the open to the pacer's up_to_bytes, not the \
         whole gap"
    );
    assert!(
        !store.is_complete().await.expect("is_complete"),
        "only one group of four was authorized, so the blob stays incomplete"
    );
}

/// A [`PacingWait`] stub that counts calls and resolves immediately.
struct CountingWait {
    calls: std::sync::atomic::AtomicUsize,
}

impl super::PacingWait for CountingWait {
    fn wait(
        &self,
        _observed: super::DownstreamFrontier,
        _reason: super::WaitReason,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async {})
    }
}

/// A [`Pacer`] stub for the `Wait` test: `Wait` on the first call, then
/// defers to [`BudgetPacer`] on every call after — modeling a window pacer
/// that frees up room only after the driver's injected wait hook fires.
struct WaitOnceThenBudget {
    waited: std::sync::atomic::AtomicBool,
}

impl crate::pacer::Pacer for WaitOnceThenBudget {
    fn decide(&self, state: &PaceState) -> PaceDecision {
        if self.waited.swap(true, std::sync::atomic::Ordering::SeqCst) {
            BudgetPacer::new().decide(state)
        } else {
            PaceDecision::Wait
        }
    }
}

#[tokio::test]
async fn wait_decision_awaits_the_pacing_hook_once_then_completes() {
    let total = GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    let pacer = WaitOnceThenBudget {
        waited: std::sync::atomic::AtomicBool::new(false),
    };
    let ctx = Arc::new(Mutex::new(healthy_ctx()));
    let wait_hook = CountingWait {
        calls: std::sync::atomic::AtomicUsize::new(0),
    };

    drive(
        &store,
        &source,
        &pacer,
        &ctx,
        &ledger,
        root,
        0,
        0,
        None,
        Some(&wait_hook),
        None,
        None,
    )
    .await
    .expect("drive completes after the one scripted Wait");

    assert_eq!(
        wait_hook.calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the driver must await the PacingWait hook exactly once for the \
         single scripted Wait decision"
    );
    assert!(store.is_complete().await.expect("is_complete"));
    let got = store.read(0, 0).await.expect("read whole blob");
    assert_eq!(got.as_ref(), plaintext.as_slice());
}

/// A [`PacingWait`] hook that simulates the downstream serve leg clearing one
/// window's worth of payment each time it is awaited: it bumps a shared
/// counter by `bump_bytes` and resolves immediately (no real sleep), so the
/// test stays deterministic. The SAME counter backs the `served_paid` reader
/// passed to `drive`, so this is the only thing that can unstick a
/// `WindowPacer::Wait`.
struct BumpDownstreamWait {
    served_paid: Arc<std::sync::atomic::AtomicU64>,
    bump_bytes: u64,
}

impl super::PacingWait for BumpDownstreamWait {
    fn wait(
        &self,
        _observed: super::DownstreamFrontier,
        _reason: super::WaitReason,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.served_paid
            .fetch_add(self.bump_bytes, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async {})
    }
}

#[tokio::test]
async fn window_pacer_gates_on_injected_served_paid() {
    // A 3-group gap with a WindowPacer window of exactly one group: the pull
    // can only run one group ahead of `served_paid` before it must `Wait`.
    // Nothing but the injected `served_paid` reader (bumped by the
    // `PacingWait` hook, standing in for the downstream serve leg clearing
    // payment) can let the drive make further progress — proving both the
    // seam wiring (`served_paid` reaches `WindowPacer` via `PaceState`) and
    // the `Wait` -> hook -> re-decide loop actually advances against it.
    let total = 3 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));
    let pacer = crate::pacer::WindowPacer::new(GROUP);
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    let served_paid_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let wait_hook = BumpDownstreamWait {
        served_paid: Arc::clone(&served_paid_counter),
        bump_bytes: GROUP,
    };
    let served_paid_reader = {
        let counter = Arc::clone(&served_paid_counter);
        move || super::DownstreamFrontier {
            served_paid: counter.load(std::sync::atomic::Ordering::SeqCst),
            serve_demand: 0,
        }
    };

    drive(
        &store,
        &source,
        &pacer,
        &ctx,
        &ledger,
        root,
        0,
        0,
        None,
        Some(&wait_hook),
        Some(&served_paid_reader),
        None,
    )
    .await
    .expect("drive completes as served_paid advances one window at a time");

    // The window forced at least the two `Wait`s a 3-group gap under a
    // 1-group window needs (group 2 and group 3 each had to wait for the
    // previous group's payment to clear downstream).
    assert!(
        served_paid_counter.load(std::sync::atomic::Ordering::SeqCst) >= 2 * GROUP,
        "the injected served_paid reader must have been advanced by the wait \
         hook for the drive to complete"
    );

    assert!(store.is_complete().await.expect("is_complete"));
    let got = store.read(0, 0).await.expect("read whole blob");
    assert_eq!(
        got.as_ref(),
        plaintext.as_slice(),
        "byte-exact after a window-paced, served-paid-gated drive"
    );
}

/// A [`PacingWait`] hook that models a caught-up, paying downstream client:
/// each wait clears one more chunk of payment, up to the pull frontier less
/// the one chunk and two group roundings that always sit between delivery
/// and the paid frontier. With `demand`, a serve leg that has drained to the
/// pull frontier also raises a serve demand one byte past it.
struct CatchingUpWait<'a> {
    source: &'a crate::source::ScriptedSource,
    served_paid: Arc<std::sync::atomic::AtomicU64>,
    serve_demand: Arc<std::sync::atomic::AtomicU64>,
    demand: bool,
}

impl CatchingUpWait<'_> {
    fn pulled(&self) -> u64 {
        self.source
            .opened_ranges()
            .iter()
            .map(|&(start, len)| start + len)
            .max()
            .unwrap_or(0)
    }
}

impl super::PacingWait for CatchingUpWait<'_> {
    fn wait(
        &self,
        _observed: super::DownstreamFrontier,
        _reason: super::WaitReason,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        use std::sync::atomic::Ordering::SeqCst;
        let pulled = self.pulled();
        let chunk = decdn_protocol::client::CHUNK_BYTES;
        let cap = pulled.saturating_sub(chunk + 2 * GROUP);
        let paid = self.served_paid.load(SeqCst);
        if paid < cap {
            self.served_paid.store((paid + chunk).min(cap), SeqCst);
        } else if self.demand {
            self.serve_demand.store(pulled + 1, SeqCst);
        }
        Box::pin(async {})
    }
}

/// With a window past [`crate::pacer::MIN_DRAW_WINDOW`], a caught-up client
/// sees the pull draw at least half the window per upstream open, except the
/// last piece of the gap, and the drive completes: the minimum draw batches
/// the room without stalling the pull. The variant with a parked serve leg
/// raising demand draws just as large, so the demand floor does not
/// collapse draws back to about one chunk.
#[tokio::test(start_paused = true)]
async fn a_large_window_draws_at_least_half_per_open_and_completes() {
    use crate::pacer::{PULL_WINDOW_FLOOR, WindowPacer};

    for demand in [false, true] {
        let window = 8 * PULL_WINDOW_FLOOR;
        assert!(
            window >= crate::pacer::MIN_DRAW_WINDOW,
            "premise: the minimum is on"
        );
        let total = 24 * PULL_WINDOW_FLOOR + 5 * GROUP;
        let (root, plaintext, _outboard) = synth_blob(usize::try_from(total).unwrap());
        let store = fresh_store(root, total);
        let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
        let source = ScriptedSource::new(plaintext.clone())
            .expect("source")
            .paying(Arc::clone(&ledger));
        let pacer = WindowPacer::new(window);
        let served_paid = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let serve_demand = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let wait_hook = CatchingUpWait {
            source: &source,
            served_paid: Arc::clone(&served_paid),
            serve_demand: Arc::clone(&serve_demand),
            demand,
        };
        let reader = {
            let (paid, dem) = (Arc::clone(&served_paid), Arc::clone(&serve_demand));
            move || super::DownstreamFrontier {
                served_paid: paid.load(std::sync::atomic::Ordering::SeqCst),
                serve_demand: dem.load(std::sync::atomic::Ordering::SeqCst),
            }
        };
        let ctx = Arc::new(Mutex::new(healthy_ctx()));

        tokio::time::timeout(
            std::time::Duration::from_mins(1),
            drive(
                &store,
                &source,
                &pacer,
                &ctx,
                &ledger,
                root,
                0,
                0,
                None,
                Some(&wait_hook),
                Some(&reader),
                None,
            ),
        )
        .await
        .expect("the drive must not wedge on the minimum draw")
        .expect("drive completes");

        assert!(store.is_complete().await.expect("is_complete"));
        let opened = source.opened_ranges();
        let (last, rest) = opened.split_last().expect("at least one open");
        assert!(
            rest.iter().all(|&(_, len)| len >= window / 2),
            "demand={demand}: every open but the last draws at least half the \
             window ({}): {opened:?}",
            window / 2
        );
        assert!(last.1 > 0);
        assert!(
            opened.len() as u64 <= total.div_ceil(window / 2) + 1,
            "demand={demand}: the open count is bounded by total / (window / 2): \
             {opened:?}"
        );
        let got = store.read(0, 0).await.expect("read whole blob");
        assert_eq!(got.as_ref(), plaintext.as_slice());
    }
}

/// A [`BlobSource`] whose upstream payment trails its delivery: each clean
/// leg commits only half of the leg's wire, so the paid frontier the driver
/// opens at stays behind the delivered frontier the pacer measures. Opens past
/// `max_opens` fail, so a driver that keeps re-opening without parking fails
/// the test instead of hanging it.
struct HalfPaySource {
    inner: ScriptedSource,
    ledger: Arc<PoolLedger>,
    leg_wire: Mutex<u64>,
    opens: std::sync::atomic::AtomicUsize,
    max_opens: usize,
}

impl BlobSource for HalfPaySource {
    type Reader = crate::source::ScriptedReader;

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<std::sync::atomic::AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        self.inner.stop_at(reader, end, range, total_bytes);
    }

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        Box::pin(async move {
            let opens = self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            anyhow::ensure!(
                opens < self.max_opens,
                "open budget of {} spent: {:?}",
                self.max_opens,
                self.inner.opened_ranges()
            );
            *self.leg_wire.lock().expect("leg wire lock") = range.wire_len();
            self.inner.open(hash, range).await
        })
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move {
            self.inner.finish(reader).await?;
            let half = *self.leg_wire.lock().expect("leg wire lock") / 2;
            self.ledger
                .issue(half, 1, crate::EpochAction::Keep, |_next, _chain| async {
                    Ok(())
                })
                .await?;
            Ok(VoucherProgress::from_cumulative(
                self.ledger.committed(),
                U256::ZERO,
            ))
        })
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.stop(reader)
    }
}

/// A [`PacingWait`] hook that counts calls and then never resolves, so a
/// drive whose window stays closed parks on it.
struct ParkingWait {
    calls: std::sync::atomic::AtomicUsize,
}

impl super::PacingWait for ParkingWait {
    fn wait(
        &self,
        _observed: super::DownstreamFrontier,
        _reason: super::WaitReason,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(std::future::pending())
    }
}

/// An in-band serve demand is fetched even when upstream payment lags
/// delivery by about one pull-window floor. The pacer measures the demand
/// from the delivered frontier, but the driver opens each draw at the paid
/// frontier, so one floor drawn from the paid frontier does not reach the
/// demand. The drive still fetches the demand within a bounded number of
/// opens of at most one floor each, stops once the demand is covered, and
/// then parks. The downstream client pays nothing throughout.
#[tokio::test(start_paused = true)]
async fn in_band_demand_converges_when_upstream_payment_lags_delivery() {
    use crate::pacer::{PULL_WINDOW_FLOOR, WindowPacer};

    const FLOOR: u64 = PULL_WINDOW_FLOOR;
    // Room past `window + 2 * FLOOR`, so an over-sized demand draw is not
    // clipped by the blob end.
    let total = 5 * FLOOR;
    let (_root, plaintext, _outboard) = synth_blob(total as usize);

    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let inner = ScriptedSource::new(plaintext).expect("source");
    let root = inner.root();
    let store = fresh_store(root, total);
    let source = HalfPaySource {
        inner,
        ledger: Arc::clone(&ledger),
        leg_wire: Mutex::new(0),
        opens: std::sync::atomic::AtomicUsize::new(0),
        max_opens: 8,
    };

    // A window of two floors, and `served_paid` stays 0, so the window never
    // slides. The first leg fills it, and half payment leaves the paid frontier
    // about one floor behind delivery.
    let window = 2 * FLOOR;
    let pacer = WindowPacer::new(window);
    // The serve leg is parked on the first byte past the closed window: one
    // byte ahead of the pull once the window fills, and so in band.
    let demand = window + 1;
    // The fixture really lags: after the first leg, one floor drawn from the
    // paid frontier stops short of the demand.
    let first_leg_wire = align_range(0, window, total).expect("align").wire_len();
    let paid_after_first_leg = crate::sink::content_paid_frontier(0, total, first_leg_wire / 2);
    assert!(
        paid_after_first_leg + FLOOR < demand,
        "one floor from the paid frontier ({paid_after_first_leg}) must not reach \
         the demand ({demand}), or this test does not cover the lag"
    );
    let downstream = || super::DownstreamFrontier {
        served_paid: 0,
        serve_demand: demand,
    };
    let wait_hook = ParkingWait {
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    let outcome = tokio::time::timeout(
        std::time::Duration::from_mins(1),
        drive(
            &store,
            &source,
            &pacer,
            &ctx,
            &ledger,
            root,
            0,
            0,
            None,
            Some(&wait_hook),
            Some(&downstream),
            None,
        ),
    )
    .await;
    assert!(
        outcome.is_err(),
        "the drive must park on the closed window, not end: {outcome:?}"
    );

    let opened = source.inner.opened_ranges();
    assert_eq!(
        opened.first(),
        Some(&(0, window)),
        "the first leg fills the window: {opened:?}"
    );
    let covering = opened
        .iter()
        .position(|&(start, len)| start < demand && start + len >= demand)
        .unwrap_or_else(|| panic!("no open covers the demand {demand}: {opened:?}"));
    assert_eq!(
        covering + 1,
        opened.len(),
        "the pull stops once the demand is covered: {opened:?}"
    );
    // After the window fills, every open is a serve-demand draw, and each
    // draws at most one floor.
    assert!(
        opened.iter().skip(1).all(|&(_, len)| len <= FLOOR),
        "each serve-demand draw is at most one floor ({FLOOR}): {opened:?}"
    );
    assert_eq!(
        wait_hook.calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the pull waits only after the demand is fetched"
    );
    assert!(
        store
            .missing_ranges(0, demand)
            .await
            .expect("missing")
            .is_empty(),
        "the demanded byte is in the store"
    );
}

/// A steal lowers the gap's end while its leg streams: the leg stops at
/// the split on its one stream, and the gap ends there with no second leg.
/// The driver hands the leg the unit's own end through every wrapper, so a
/// paid pull caps its pay-ahead at the split ([`crate::BlobSource::stop_at`]).
#[tokio::test]
async fn fill_gap_stops_its_leg_at_a_lowered_end() {
    let total = 8 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let (gate, held) = tokio::sync::watch::channel(false);
    let source = ScriptedSource::new(plaintext)
        .expect("source")
        .gated_on(held)
        .paying(Arc::clone(&ledger));
    let primed = crate::source::PrimedSource::new(source);
    let source = primed.inner();
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));
    let mut counters = super::DriveCounters::new();
    let stop_at = Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX));
    let fill = super::fill_gap(
        &store,
        &primed,
        &pacer,
        &ctx,
        &ledger,
        root,
        0,
        total,
        &mut counters,
        None,
        None,
        None,
        None,
        None,
        None,
        Some(&stop_at),
    );
    // Lower the end once the leg is open, then let it stream.
    let steal = async {
        while source.opened_ranges().is_empty() {
            tokio::task::yield_now().await;
        }
        stop_at.store(3 * GROUP, std::sync::atomic::Ordering::Release);
        gate.send_replace(true);
    };
    let (filled, ()) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        futures_util::future::join(fill, steal),
    )
    .await
    .expect("the gap ends at the split");
    filled.expect("a stopped leg ends the gap cleanly");

    assert_eq!(
        source.opened_ranges(),
        vec![(0, total)],
        "one leg, no reopen"
    );
    assert_eq!(source.stopped_pulls(), 1, "the leg stops at the split");
    let kept = align_range(0, 3 * GROUP, total).expect("align");
    assert_eq!(
        &store.present_ranges().await.expect("present"),
        kept.chunk_ranges()
    );
    assert_eq!(
        ledger.committed().bytes,
        U256::from(kept.wire_len()),
        "the mock bills the stopped leg for the wire up to the split"
    );
    let calls = source.stop_ats();
    assert_eq!(calls.len(), 1, "the driver caps the one leg it opens");
    let (fetch_start, fetch_end, claimed, end) = calls.first().expect("one call");
    assert_eq!((*fetch_start, *fetch_end, *claimed), (0, total, total));
    assert!(
        Arc::ptr_eq(end, &stop_at),
        "the leg reads the unit's own end, not a copy"
    );
}

/// A source that claims `total_bytes == 0` for a NON-empty root (#1054) is a
/// paid-but-wrong delivery: the empty store has no gap to pull and no chunk
/// group for any decoder to anchor, so without the up-front root check the
/// driver would finalize an empty blob under an arbitrary hash. The check is
/// the driver's, so it holds for every consumer the driver serves — the CLI's
/// ranged store and the node's cache admit alike.
#[tokio::test]
async fn drive_rejects_an_empty_claim_for_a_non_empty_root() {
    let wanted = *blake3::hash(b"not the empty blob").as_bytes();
    let store = fresh_store(wanted, 0);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(Vec::new()).expect("source");
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    let err = drive(
        &store, &source, &pacer, &ctx, &ledger, wanted, 0, 0, None, None, None, None,
    )
    .await
    .expect_err("an empty claim for a non-empty root must fail");
    assert!(
        err.downcast_ref::<crate::HashMismatch>().is_some(),
        "must surface the typed HashMismatch, got: {err:#}"
    );
    assert_eq!(
        source.opened_ranges(),
        Vec::new(),
        "nothing is pulled on the way out"
    );
}

/// The empty root IS the one hash a `total_bytes == 0` claim can carry: the
/// driver finalizes it with nothing pulled and nothing paid.
#[tokio::test]
async fn drive_accepts_the_empty_blob_under_the_empty_root() {
    let root = *blake3::hash(&[]).as_bytes();
    let store = fresh_store(root, 0);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(Vec::new()).expect("source");
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));

    drive(
        &store, &source, &pacer, &ctx, &ledger, root, 0, 0, None, None, None, None,
    )
    .await
    .expect("the empty blob under the empty root completes");
    assert_eq!(source.delivered_bytes(), 0, "nothing to pull");
    assert_eq!(ledger.committed().bytes, U256::ZERO, "nothing to pay");
}

/// A store whose ingest verifies and drains every leg but keeps nothing: its
/// queries answer from an empty store, so every range stays missing after a
/// leg that returned `Ok`.
struct ForgetfulStore {
    empty: ClientRangedStore,
    sink: ClientRangedStore,
}

impl RangedStore for ForgetfulStore {
    fn total_bytes(&self) -> u64 {
        self.empty.total_bytes()
    }
    fn present_ranges(&self) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        self.empty.present_ranges()
    }
    fn missing_ranges(
        &self,
        byte_offset: u64,
        byte_len: u64,
    ) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        self.empty.missing_ranges(byte_offset, byte_len)
    }
    fn admit(
        &self,
        range: AlignedRange,
        bao_bytes: Bytes,
    ) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.sink.admit(range, bao_bytes)
    }
    fn read(&self, byte_offset: u64, byte_len: u64) -> decdn_bao_range::RangedFuture<'_, Bytes> {
        self.empty.read(byte_offset, byte_len)
    }
    fn is_complete(&self) -> decdn_bao_range::RangedFuture<'_, bool> {
        self.empty.is_complete()
    }
    fn finalize(&self) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.empty.finalize()
    }
}

impl crate::source::IngestStore for ForgetfulStore {
    fn ingest_stream<'a, R>(
        &'a self,
        range: &'a AlignedRange,
        reader: R,
        on_progress: Option<&'a (dyn Fn(u64) + Send + Sync)>,
        claimed_total: u64,
        stop_at: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> crate::source::IngestFuture<'a, R>
    where
        R: crate::source::BaoRangeReader + 'a,
    {
        crate::source::IngestStore::ingest_stream(
            &self.sink,
            range,
            reader,
            on_progress,
            claimed_total,
            stop_at,
        )
    }
}

/// Drive `[0, total)` of `store` from `source` under a hard timeout, so a
/// drive that re-opens forever fails the test instead of hanging it.
async fn drive_bounded<St: crate::source::IngestStore>(
    store: &St,
    source: &ScriptedSource,
    ledger: &Arc<PoolLedger>,
) -> anyhow::Result<()> {
    let pacer = BudgetPacer::new();
    let ctx = Arc::new(Mutex::new(healthy_ctx()));
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        drive(
            store,
            source,
            &pacer,
            &ctx,
            ledger,
            source.root(),
            0,
            0,
            None,
            None,
            None,
            None,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("drive re-opened without end"))?
}

fn clean_leg() -> super::CleanLeg {
    super::CleanLeg {
        offset: 0,
        len: 3 * GROUP,
        paid_frontier: GROUP,
        delivered_frontier: 2 * GROUP,
    }
}

/// Either frontier moving clears a clean leg; neither moving stalls it and
/// carries the credited wire.
#[test]
fn a_clean_leg_stalls_only_when_neither_frontier_moves() {
    let leg = clean_leg();
    assert!(leg.stalled(2 * GROUP, 2 * GROUP, 9).is_none(), "paid moved");
    assert!(
        leg.stalled(GROUP, 3 * GROUP, 9).is_none(),
        "delivered moved"
    );
    let stuck = leg.stalled(GROUP, 2 * GROUP, 9).expect("neither moved");
    assert_eq!(
        (
            stuck.offset,
            stuck.len,
            stuck.paid_frontier,
            stuck.delivered_frontier
        ),
        (0, 3 * GROUP, GROUP, 2 * GROUP)
    );
    assert_eq!(stuck.paid_wire, 9);
    assert!(
        leg.stalled(0, 0, 0).is_some(),
        "a frontier that fell back is no progress either"
    );
}

/// #2194: a leg that streams, pays and finishes `Ok` while the store still
/// reports its range missing ends the gap with [`LegNoProgress`] after that
/// one open. It never re-opens (and re-pays) the identical range.
#[tokio::test]
async fn a_clean_leg_the_store_does_not_keep_is_never_reopened() {
    let total = 3 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let store = ForgetfulStore {
        empty: fresh_store(root, total),
        sink: fresh_store(root, total),
    };
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(&ledger));

    let err = drive_bounded(&store, &source, &ledger)
        .await
        .expect_err("a leg that leaves both frontiers put fails the gap");

    let stuck = err
        .downcast_ref::<LegNoProgress>()
        .unwrap_or_else(|| panic!("expected LegNoProgress, got {err:#}"));
    assert_eq!((stuck.offset, stuck.len), (0, total));
    assert!(
        stuck.paid_wire > 0,
        "the ledger paid; the store dropped the bytes"
    );
    assert_eq!(
        source.opened_ranges(),
        vec![(0, total)],
        "one open, no repeat"
    );
    assert_eq!(
        crate::classify(&err),
        crate::Fault::Source,
        "another source may still fill the gap"
    );
}

/// A store that keeps every leg it ingests except one range of the first
/// leg: that leg pays for the whole gap and leaves a hole with present bytes
/// after it. Queries answer from `view`, which holds only what was kept. A
/// `sticky` hole drops that range from every leg, so the store never keeps it.
struct HoleOnceStore {
    view: ClientRangedStore,
    sink: ClientRangedStore,
    plaintext: Vec<u8>,
    outboard: Bytes,
    hole: Mutex<Option<(u64, u64)>>,
    sticky: bool,
}

impl RangedStore for HoleOnceStore {
    fn total_bytes(&self) -> u64 {
        self.view.total_bytes()
    }
    fn present_ranges(&self) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        self.view.present_ranges()
    }
    fn missing_ranges(
        &self,
        byte_offset: u64,
        byte_len: u64,
    ) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        self.view.missing_ranges(byte_offset, byte_len)
    }
    fn admit(
        &self,
        range: AlignedRange,
        bao_bytes: Bytes,
    ) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.view.admit(range, bao_bytes)
    }
    fn read(&self, byte_offset: u64, byte_len: u64) -> decdn_bao_range::RangedFuture<'_, Bytes> {
        self.view.read(byte_offset, byte_len)
    }
    fn is_complete(&self) -> decdn_bao_range::RangedFuture<'_, bool> {
        self.view.is_complete()
    }
    fn finalize(&self) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.view.finalize()
    }
}

impl crate::source::IngestStore for HoleOnceStore {
    fn ingest_stream<'a, R>(
        &'a self,
        range: &'a AlignedRange,
        reader: R,
        on_progress: Option<&'a (dyn Fn(u64) + Send + Sync)>,
        claimed_total: u64,
        stop_at: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> crate::source::IngestFuture<'a, R>
    where
        R: crate::source::BaoRangeReader + 'a,
    {
        Box::pin(async move {
            let out = crate::source::IngestStore::ingest_stream(
                &self.sink,
                range,
                reader,
                on_progress,
                claimed_total,
                stop_at,
            )
            .await?;
            let (start, end) = (range.fetch_start(), range.fetch_end());
            let hole = {
                let mut hole = self.hole.lock().unwrap();
                if self.sticky { *hole } else { hole.take() }
            };
            let kept = match hole {
                Some((hole, len)) => vec![(start, hole), (hole + len, end)],
                None => vec![(start, end)],
            };
            let total = self.view.total_bytes();
            for (from, to) in kept.into_iter().filter(|(from, to)| to > from) {
                let aligned = align_range(from, to - from, total).expect("align kept");
                preadmit(&self.view, &self.plaintext, &self.outboard, &aligned).await;
            }
            Ok(out)
        })
    }
}

/// #2328: a paid leg the store keeps only in part leaves a hole mid-gap with
/// present bytes after it. The next leg opens at the hole, so the gap fills
/// and the drive completes.
#[tokio::test]
async fn a_hole_behind_present_bytes_is_refilled_from_the_hole() {
    let total = 4 * GROUP;
    let (root, plaintext, outboard) = synth_blob(total as usize);
    let store = HoleOnceStore {
        view: fresh_store(root, total),
        sink: fresh_store(root, total),
        plaintext: plaintext.clone(),
        outboard,
        hole: Mutex::new(Some((GROUP, GROUP))),
        sticky: false,
    };
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.clone())
        .expect("source")
        .paying(Arc::clone(&ledger));

    drive_bounded(&store, &source, &ledger)
        .await
        .expect("the leg after the hole fills the gap");

    assert_eq!(
        source.opened_ranges(),
        vec![(0, total), (GROUP, total - GROUP)],
        "the second leg opens at the hole"
    );
    assert!(store.view.is_complete().await.expect("complete"));
    assert_eq!(
        store.view.read(0, total).await.expect("read").as_ref(),
        plaintext.as_slice()
    );
}

/// #2328: a hole the store never keeps holds both frontiers at the hole. The
/// leg that opens there moves neither, so the gap ends with
/// [`LegNoProgress`] after two opens rather than re-paying the hole forever.
#[tokio::test]
async fn a_hole_the_store_never_keeps_ends_the_gap_after_two_opens() {
    let total = 4 * GROUP;
    let (root, plaintext, outboard) = synth_blob(total as usize);
    let store = HoleOnceStore {
        view: fresh_store(root, total),
        sink: fresh_store(root, total),
        plaintext: plaintext.clone(),
        outboard,
        hole: Mutex::new(Some((GROUP, GROUP))),
        sticky: true,
    };
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(&ledger));

    let err = drive_bounded(&store, &source, &ledger)
        .await
        .expect_err("a hole the store never keeps cannot complete the gap");

    let stuck = err
        .downcast_ref::<LegNoProgress>()
        .unwrap_or_else(|| panic!("expected LegNoProgress, got {err:#}"));
    assert_eq!(
        stuck.delivered_frontier, GROUP,
        "the frontier stops at the hole"
    );
    assert_eq!(
        source.opened_ranges(),
        vec![(0, total), (GROUP, total - GROUP)],
        "one open at the gap start, one at the hole, no repeat"
    );
}

/// The contiguous frontier stops at the first missing range in the gap,
/// whatever lies past it, and reaches the gap's end when nothing is missing.
#[test]
fn the_delivered_frontier_stops_at_the_first_hole() {
    let total = 8 * GROUP;
    let chunks = |from: u64, to: u64| {
        bao_tree::ChunkRanges::from(
            bao_tree::ChunkNum(from / super::CHUNK_BYTES)
                ..bao_tree::ChunkNum(to / super::CHUNK_BYTES),
        )
    };
    let frontier = |missing: &bao_tree::ChunkRanges| {
        super::contiguous_frontier(missing, total, GROUP, 7 * GROUP)
    };
    assert_eq!(frontier(&chunks(3 * GROUP, 4 * GROUP)), 3 * GROUP);
    assert_eq!(
        frontier(&(chunks(3 * GROUP, 4 * GROUP) | chunks(6 * GROUP, 7 * GROUP))),
        3 * GROUP,
        "a later hole does not move it"
    );
    assert_eq!(
        frontier(&chunks(0, 2 * GROUP)),
        GROUP,
        "clamped to the gap start"
    );
    assert_eq!(frontier(&bao_tree::ChunkRanges::empty()), 7 * GROUP);
}

/// A source that delivers part of a range unpaid, then raises a funding
/// rejection: the credit window let it stream ahead of the voucher.
fn delivers_then_rejects_funding(plaintext: Vec<u8>, ledger: &Arc<PoolLedger>) -> ScriptedSource {
    ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(ledger))
        .fault_once_after(3 * GROUP as usize, || {
            anyhow::Error::new(UpstreamVoucherRejected {
                reason: VoucherRejectReason::PoolExhausted,
                bundle: None,
            })
        })
}

/// Drive the whole blob once on `ledger`, with the lane's deposit raised.
async fn drive_whole(
    store: &ClientRangedStore,
    source: &ScriptedSource,
    ledger: &Arc<PoolLedger>,
    root: [u8; 32],
) -> anyhow::Result<()> {
    let ctx = Arc::new(Mutex::new(healthy_ctx()));
    drive(
        store,
        source,
        &BudgetPacer::new(),
        &ctx,
        ledger,
        root,
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await
}

/// After a lost connection the next drive on the same lane resumes at the
/// store's verified frontier: the bytes the leg verified are never fetched
/// again, and the payer pays for no byte twice.
#[tokio::test(start_paused = true)]
async fn a_lost_connection_resumes_at_the_verified_frontier() {
    let total = 6 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext)
        .expect("source")
        .paying(Arc::clone(&ledger))
        .fault_once_after(3 * GROUP as usize, || {
            anyhow::anyhow!("frame I/O error: connection lost")
        });

    let err = drive_whole(&store, &source, &ledger, root)
        .await
        .expect_err("the lost connection ends the lane");
    assert_ne!(crate::classify(&err), crate::Fault::Unaffordable, "{err:#}");
    assert_eq!(
        ledger.trust().lost(),
        0,
        "a mere disconnect is not a write-off: nothing is booked lost"
    );
    let missing = store.missing_ranges(0, 0).await.expect("missing");
    let delivered = contiguous_byte_ranges(&missing, total)
        .first()
        .map_or(total, |&(start, _)| start);
    assert!(delivered > 0, "the first leg verified bytes");

    drive_whole(&store, &source, &ledger, root)
        .await
        .expect("the same lane resumes");
    assert!(store.is_complete().await.expect("is_complete"));
    let opened = source.opened_ranges();
    assert_eq!(
        opened.get(1).map(|&(start, _)| start),
        Some(delivered),
        "the next leg opens at the verified frontier: {opened:?}"
    );
}

/// A blob of six groups that a funding stop has left partly delivered and
/// unpaid on `ledger`, then driven again on the same lane through `faults`,
/// one per open, with the lane's deposit raised. Returns the source (whose
/// `opened_ranges` lists the real opens, the faulting ones excluded), the
/// delivered frontier the funding stop left, and the whole blob's wire size.
async fn resume_after_a_funding_stop(
    ledger: &Arc<PoolLedger>,
    faults: impl FnOnce(&PoolContext, u64) -> Vec<anyhow::Error>,
) -> (ScriptedSource, u64, u64) {
    let total = 6 * GROUP;
    let (root, plaintext, _outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let source = delivers_then_rejects_funding(plaintext, ledger);

    let err = drive_whole(&store, &source, ledger, root)
        .await
        .expect_err("the funding rejection ends the lane");
    assert_eq!(crate::classify(&err), crate::Fault::Unaffordable, "{err:#}");
    let missing = store.missing_ranges(0, 0).await.expect("missing");
    let delivered = contiguous_byte_ranges(&missing, total)
        .first()
        .map_or(total, |&(start, _)| start);
    assert!(
        delivered > GROUP,
        "the credit window delivered more than the group the node will hold vouchers for"
    );

    let one_group_wire = align_range(0, GROUP, total).expect("align").wire_len();
    let ctx = healthy_ctx();
    let faulting = FaultingOpens::new(source.clone(), faults(&ctx, one_group_wire));
    drive(
        &store,
        &faulting,
        &BudgetPacer::new(),
        &Arc::new(Mutex::new(ctx)),
        ledger,
        root,
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await
    .expect("the healed lane completes the fetch");
    assert!(store.is_complete().await.expect("is_complete"));
    let whole_wire = align_range(0, 0, total).expect("align").wire_len();
    (source, delivered, whole_wire)
}

/// A healed rejection resumes at the delivered frontier: the next leg does not
/// fetch and pay for the delivered span again.
#[tokio::test(start_paused = true)]
async fn a_healed_rejection_resumes_at_the_delivered_frontier() {
    let ledger = ledger_ahead_of_the_node();
    let (source, delivered, _whole_wire) =
        resume_after_a_funding_stop(&ledger, |ctx, _wire| vec![underpaid(ctx, 60)]).await;

    let opened = source.opened_ranges();
    assert_eq!(
        opened.get(1).map(|&(start, _)| start),
        Some(delivered),
        "the leg after the heal opens at the delivered frontier: {opened:?}"
    );
}

/// Drive `[offset, +len)` of `plaintext` from a paying source capped at `cap`
/// held bytes, into `store`. Returns the drive's result and the source.
async fn drive_capped(
    store: &ClientRangedStore,
    plaintext: &[u8],
    cap: u64,
    offset: u64,
    len: u64,
) -> (anyhow::Result<()>, ScriptedSource) {
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(plaintext.to_vec())
        .expect("source")
        .paying(Arc::clone(&ledger))
        .capped(cap);
    let result = drive(
        store,
        &source,
        &BudgetPacer::new(),
        &Arc::new(Mutex::new(healthy_ctx())),
        &ledger,
        store.root(),
        offset,
        len,
        None,
        None,
        None,
        None,
    )
    .await;
    (result, source)
}

/// The cap bounds the bytes held for a blob, not the offsets read from it: a
/// range that lies wholly past the cap's offset is pulled while the bytes
/// held stay within the cap.
#[tokio::test]
async fn a_range_past_the_cap_offset_is_pulled_while_held_bytes_fit() {
    let total = 8 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let (result, source) = drive_capped(&store, &plaintext, 2 * GROUP, 5 * GROUP, 2 * GROUP).await;
    result.expect("a range within the cap's held bytes is pulled at any offset");
    assert_eq!(source.opened_ranges(), vec![(5 * GROUP, 2 * GROUP)]);
    assert_eq!(
        store
            .read(5 * GROUP, 2 * GROUP)
            .await
            .expect("read")
            .as_ref(),
        &plaintext[(5 * GROUP) as usize..(7 * GROUP) as usize]
    );
}

/// A store that already holds the cap's worth of a blob opens no leg for a
/// missing range: the drive ends with `BlobTooLarge` before any byte is
/// pulled or paid for.
#[tokio::test]
async fn a_pull_into_a_full_cap_ends_before_it_opens() {
    let total = 8 * GROUP;
    let (root, plaintext, outboard) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    preadmit(
        &store,
        &plaintext,
        &outboard,
        &align_range(0, 2 * GROUP, total).expect("align"),
    )
    .await;
    let (result, source) = drive_capped(&store, &plaintext, 2 * GROUP, 5 * GROUP, GROUP).await;
    let err = result.expect_err("no room is left under the cap");
    let too_large = err
        .downcast_ref::<crate::BlobTooLarge>()
        .unwrap_or_else(|| panic!("the cap ends the drive as BlobTooLarge: {err:#}"));
    assert_eq!(too_large.ceiling, 2 * GROUP);
    assert_eq!(
        too_large.reached,
        3 * GROUP,
        "held bytes once the gap lands"
    );
    assert!(source.opened_ranges().is_empty(), "no leg opens");
}

/// A gap with more missing bytes than the cap leaves room for pulls up to
/// the cap and then ends with `BlobTooLarge`: the legs stop at the cap's
/// worth of new bytes rather than at an offset.
#[tokio::test]
async fn a_gap_over_the_cap_pulls_up_to_the_cap_then_ends() {
    let total = 8 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let (result, source) = drive_capped(&store, &plaintext, 2 * GROUP, 4 * GROUP, 4 * GROUP).await;
    let err = result.expect_err("the gap holds more than the cap");
    assert!(
        err.downcast_ref::<crate::BlobTooLarge>().is_some(),
        "{err:#}"
    );
    assert_eq!(source.opened_ranges(), vec![(4 * GROUP, 2 * GROUP)]);
    let held = ranges_content_len(&store.present_ranges().await.expect("present"), total);
    assert_eq!(held, 2 * GROUP, "the store holds exactly the cap");
}

/// `streamed_first_leg` is the range a streamed drive opens first on an empty
/// store (#2644), for a whole blob, a prefix window and a window off a chunk
/// boundary, on a blob longer than the read-ahead window and on one shorter.
/// A size open that pulls this range primes the pull the drive adopts.
#[tokio::test]
async fn streamed_first_leg_is_the_range_a_streamed_drive_opens_first() {
    let pacer = crate::streamer::stream_pacer(0);
    let window = crate::pacer::PULL_WINDOW_FLOOR;
    let off_chunk = 5 * 1024 + 17;
    for total in [3 * window + 1234, window / 2] {
        let (root, plaintext, _) = synth_blob(total as usize);
        for (offset, len) in [
            (0, 0),
            (0, window + 5000),
            (off_chunk, 0),
            (off_chunk, 2 * GROUP + 3),
        ] {
            let case = format!("total {total}, window ({offset}, {len})");
            let want = super::streamed_first_leg(&pacer, (offset, len), 0, total)
                .unwrap_or_else(|| panic!("{case}: a leg"));
            let store = fresh_store(root, total);
            let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
            let source = ScriptedSource::new(plaintext.clone())
                .expect("source")
                .paying(Arc::clone(&ledger));
            let downstream = || super::DownstreamFrontier {
                served_paid: u64::MAX,
                serve_demand: 0,
            };
            drive(
                &store,
                &source,
                &pacer,
                &Arc::new(Mutex::new(healthy_ctx())),
                &ledger,
                root,
                offset,
                len,
                None,
                None,
                Some(&downstream),
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("{case}: drive: {e:#}"));
            assert_eq!(
                source.opened_ranges().first().copied(),
                Some((want.fetch_start(), want.fetch_len())),
                "{case}"
            );
        }
    }
    let total = 3 * window;
    assert!(
        super::streamed_first_leg(&pacer, (total, 0), 0, total).is_none(),
        "a window past the end holds no byte"
    );
    let capped = super::streamed_first_leg(&pacer, (0, 0), 2 * GROUP, total).expect("a leg");
    assert_eq!(
        capped.fetch_len(),
        2 * GROUP,
        "the cap on held bytes cuts the leg"
    );
}

/// A streamed drive adopts a pull primed at [`super::streamed_first_leg`]
/// (#2644): on a blob longer than the read-ahead window, the drive's first leg
/// is the primed pull, so no leg opens offset `0` a second time. A pull primed
/// at the whole blob starts where that leg starts, so the drive narrows it to
/// the leg ([`crate::BlobSource::narrow`]) and opens offset `0` no second time
/// either.
#[tokio::test]
async fn a_streamed_drive_adopts_a_pull_primed_at_its_first_leg() {
    let pacer = crate::streamer::stream_pacer(0);
    let total = 3 * crate::pacer::PULL_WINDOW_FLOOR + 1234;
    let (root, plaintext, _) = synth_blob(total as usize);
    for (primed_at, opens_of_zero) in [
        (
            super::streamed_first_leg(&pacer, (0, 0), 0, total).expect("a leg"),
            1,
        ),
        (align_range(0, 0, total).expect("align"), 1),
    ] {
        let store = fresh_store(root, total);
        let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
        let primed = PrimedSource::new(
            ScriptedSource::new(plaintext.clone())
                .expect("source")
                .paying(Arc::clone(&ledger)),
        );
        let (header, reader) = primed
            .inner()
            .open(root, primed_at.clone())
            .await
            .expect("priming open");
        primed.prime_next(root, primed_at, header, reader, tokio::time::Instant::now());
        let downstream = || super::DownstreamFrontier {
            served_paid: u64::MAX,
            serve_demand: 0,
        };
        drive(
            &store,
            &primed,
            &pacer,
            &Arc::new(Mutex::new(healthy_ctx())),
            &ledger,
            root,
            0,
            0,
            None,
            None,
            Some(&downstream),
            None,
        )
        .await
        .expect("drive");
        let opened = primed.inner().opened_ranges();
        assert_eq!(
            opened.iter().filter(|&&(start, _)| start == 0).count(),
            opens_of_zero,
            "opens: {opened:?}"
        );
        assert_eq!(
            store.read(0, 0).await.expect("read").as_ref(),
            plaintext.as_slice()
        );
    }
}

/// The `UnderFold | AmountRegression` arm of the watermark heal: an
/// `AmountRegression` rejection whose bundle the ledger already covers
/// resolves as a retry ([`crate::Healed::Stale`]) WITHOUT moving the
/// ledger — and retires the live chain the node never adopted, so the retry
/// opens a fresh root instead of re-anchoring under the refused one and
/// drawing the same rejection again.
#[tokio::test]
async fn an_amount_regression_bundle_behind_the_ledger_retires_the_unadopted_chain() {
    let ledger = PoolLedger::new(Cumulative::default());
    // The restarted-payer shape: the ledger opens a fresh chain the node never
    // adopts and pays two chunks ahead under it.
    ledger
        .issue(0, 10, crate::EpochAction::Open, |_next, _chain| async {
            Ok(())
        })
        .await
        .expect("open a chain");
    for _ in 0..2u8 {
        ledger
            .meter(ledger.chain_root(), |_released| async { Ok(()) })
            .await
            .expect("release a reveal");
    }
    let root = ledger.chain_root().expect("a live chain is metered");
    let committed = ledger.committed();
    // The node's bundle sits one chunk BEHIND the ledger's committed watermark.
    let bundle = committed.amount - U256::from(10u64);

    let err = anyhow::Error::new(UpstreamVoucherRejected {
        reason: VoucherRejectReason::AmountRegression,
        bundle: None,
    });
    let healed = crate::heal_watermark_desync(&err, bundle, &ledger).await;
    assert_eq!(
        healed,
        Some(crate::Healed::Stale),
        "a covered AmountRegression bundle retries from the ledger"
    );
    assert_eq!(
        ledger.committed(),
        committed,
        "the heal moves no watermark: the ledger already covers the bundle"
    );
    assert_ne!(ledger.chain_root(), Some(root), "the refused root is gone");
    assert_eq!(
        ledger.chain_root(),
        None,
        "the unadopted chain is retired, so the retry opens a fresh one"
    );
}

/// A pull primed for a longer range answers an open of a shorter range from
/// the same start, narrowed: the drive reads the shorter range's encoding as
/// the pull's prefix and stops the pull at its end, with no second open.
#[tokio::test]
async fn a_primed_pull_narrows_to_a_shorter_range_from_its_start() {
    let total = 4 * GROUP;
    let (root, plaintext, _) = synth_blob(total as usize);
    let store = fresh_store(root, total);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let primed = PrimedSource::new(
        ScriptedSource::new(plaintext.clone())
            .expect("source")
            .paying(Arc::clone(&ledger)),
    );
    let whole = align_range(0, 0, total).expect("align");
    let (header, reader) = primed
        .inner()
        .open(root, whole.clone())
        .await
        .expect("priming open");
    primed.prime_next(root, whole, header, reader, tokio::time::Instant::now());
    let pacer = BudgetPacer::new();
    let half = 2 * GROUP;
    drive(
        &store,
        &primed,
        &pacer,
        &Arc::new(Mutex::new(healthy_ctx())),
        &ledger,
        root,
        0,
        half,
        None,
        None,
        None,
        None,
    )
    .await
    .expect("drive");
    assert_eq!(
        primed.inner().opened_ranges(),
        vec![(0, total)],
        "the primed pull serves the half with no second open"
    );
    assert_eq!(primed.inner().stopped_pulls(), 1, "the narrowed pull stops");
    assert_eq!(
        store.read(0, half).await.expect("read").as_ref(),
        plaintext.get(..half as usize).expect("half")
    );
}
