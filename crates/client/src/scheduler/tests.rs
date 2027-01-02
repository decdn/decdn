mod slow_sources;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use decdn_incentive::LaneKey;
use decdn_protocol::client::StreamError;
use decdn_protocol::{Coverage, DISCOVERY_BLOCK_BYTES, num_blocks};

use super::{AcquireEnv, AcquireTarget, ConsumptionPacing, LANE_WATCHDOG, LaneLease, acquire};
use crate::driver::{PoolExhausted, ranges_content_len};
use crate::fault::{FatalScope, Fault, classify};
use crate::health::{Health, PeerHealth};
use crate::ledgers::{LaneHandle, LaneLedgers};
use crate::pacer::{BudgetPacer, PaceDecision, PaceState, Pacer};
use crate::recovery::RecoveryGate;
use crate::source::{BlobSource, FakeFunder, Funder, Recovery, ScriptedSource, ctx_with};
use crate::source_set::{NoAffordableSource, NoSourceHasBlob, SourceSet, StaticSources};
use crate::stop::{GaveUp, StopPolicy};
use crate::streamer::StreamCandidate;
use crate::{
    ClientRangedStore, Cumulative, PoolContext, PoolLedger, ProvenSize, UpstreamRefused,
    UpstreamVoucherRejected,
};
use decdn_bao_range::RangedStore;
use std::assert_matches;

/// A deterministic blob of `len` bytes: the same synth as the `source` unit
/// tests, so a `ScriptedSource` over it yields verifiable wire.
fn blob(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// A `tracing_subscriber::fmt` writer that keeps every line it is handed.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl CapturedLog {
    /// Everything written so far.
    fn text(&self) -> String {
        String::from_utf8_lossy(
            &self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .into_owned()
    }
}

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A shared handle to a healthy buyer context (huge deposit so the pacer never
/// tops up) paying the given `provider`.
fn ctx_for(provider: u8) -> Arc<Mutex<PoolContext>> {
    Arc::new(Mutex::new(ctx_with(provider, U256::from(u128::MAX))))
}

/// One paid source for [`StaticSources`]: `source` paying `ledger`, with a
/// context pinned to `provider` and a huge deposit. Hand it a clone of a
/// [`ScriptedSource`] and keep the original: clones share the opened and
/// delivered counters the assertions read.
fn candidate<S>(
    source: S,
    ledger: Arc<PoolLedger>,
    provider: u8,
    coverage: Option<Coverage>,
) -> StreamCandidate<S> {
    candidate_ctx(source, ledger, ctx_for(provider), coverage)
}

/// [`candidate`] with an explicit pool context.
fn candidate_ctx<S>(
    source: S,
    ledger: Arc<PoolLedger>,
    ctx: Arc<Mutex<PoolContext>>,
    coverage: Option<Coverage>,
) -> StreamCandidate<S> {
    StreamCandidate {
        source,
        ctx,
        ledger,
        coverage,
        lease: LaneLease::new(()),
        widen: None,
    }
}

/// A fresh funding recovery gate for one fetch.
fn recovery_gate() -> RecoveryGate {
    RecoveryGate::new()
}

/// A funder with no way to add funds: a funding recovery step ends the fetch
/// "funding needed".
fn no_funding() -> FakeFunder {
    FakeFunder::new(Recovery::Unavailable)
}

/// An in-memory store that exports to `b` in a tempdir, whose path is
/// returned so the test can read the finalized blob back off disk.
fn fresh_store(root: [u8; 32], total: u64) -> (ClientRangedStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmp dir");
    let store = ClientRangedStore::in_memory(root, total).exporting_to(dir.path().join("b"));
    (store, dir)
}

/// Everything [`run_acquire_with`] takes beyond the target and the sources.
struct Knobs<'a> {
    max_lanes: usize,
    give_up_after: Option<Duration>,
    on_progress: Option<&'a (dyn Fn(u64, u64) + Send + Sync)>,
    ledgers: Option<&'a LaneLedgers>,
    pacing: Option<&'a ConsumptionPacing<'a>>,
    health: Arc<PeerHealth>,
    max_blob_bytes: u64,
}

impl Knobs<'_> {
    fn lanes(max_lanes: usize) -> Self {
        Self {
            max_lanes,
            give_up_after: None,
            on_progress: None,
            ledgers: None,
            pacing: None,
            health: Arc::default(),
            max_blob_bytes: 0,
        }
    }
}

/// Acquire the whole `root` blob from `provider`'s candidates.
async fn run_acquire_with<S: BlobSource>(
    store: &ClientRangedStore,
    provider: &StaticSources<S>,
    root: [u8; 32],
    pacer: &impl Pacer,
    funder: &impl Funder,
    knobs: Knobs<'_>,
) -> anyhow::Result<()> {
    let total = store.total_bytes();
    let mut set = SourceSet::new(provider, root, knobs.health, provider.holders());
    let stop = StopPolicy::new(
        false,
        knobs.give_up_after.or(Some(Duration::from_hours(1))),
        Arc::default(),
    );
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            // The whole blob: one tail that runs to the end the bound names.
            ranges: &[(0, 0)],
        },
        &mut set,
        &AcquireEnv {
            pacer,
            funder,
            recovery: &gate,
            credentials: None,
            max_lanes: knobs.max_lanes,
            stop: &stop,
            on_progress: knobs.on_progress,
            ledgers: knobs.ledgers,
            pacing: knobs.pacing,
            max_blob_bytes: knobs.max_blob_bytes,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_acquire(
    store: &ClientRangedStore,
    provider: &StaticSources<ScriptedSource>,
    root: [u8; 32],
    total: u64,
    pacer: &impl Pacer,
    funder: &impl Funder,
    max_lanes: usize,
    give_up_after: Option<Duration>,
) -> anyhow::Result<()> {
    assert_eq!(store.total_bytes(), total);
    run_acquire_with(
        store,
        provider,
        root,
        pacer,
        funder,
        Knobs {
            give_up_after,
            ..Knobs::lanes(max_lanes)
        },
    )
    .await
}

#[tokio::test]
async fn two_sources_fetch_large_blob_byte_identical() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    // Each source pays its OWN lane (its own provider + ledger); one shared
    // pool deposit backs both. Both hold the whole blob.
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let total = src_a.total_bytes();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_a.clone(), ledger_a, 0xA1, None),
        candidate(src_b.clone(), ledger_b, 0xB2, None),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;

    store.finalize().await?;

    // Whole blob present and byte-identical.
    let got = std::fs::read(dir.path().join("b"))?;
    assert_eq!(got.len(), data.len(), "assembled length matches");
    assert_eq!(got, data, "assembled bytes byte-identical to source blob");

    // Both sources actually contributed (work was parallelized, not all
    // from one).
    assert!(
        src_a.opened_bytes() > 0 && src_b.opened_bytes() > 0,
        "both sources must have served work: a={} b={}",
        src_a.opened_bytes(),
        src_b.opened_bytes()
    );
    // Coverage: at least the whole blob's bytes were opened across the set
    // (a tail-steal boundary may cause a bounded, idempotent re-fetch).
    assert!(
        src_a.opened_bytes() + src_b.opened_bytes() >= data.len() as u64,
        "the two sources together must cover the whole blob"
    );
    Ok(())
}

/// The delivery progress the bar reads is ONE monotonic whole-blob position,
/// not each lane's divergent local `base_present + received`. Two concurrent
/// full holders each split the blob and report through the SAME callback; the
/// callback records every position it is handed. A progress bar must never go
/// backwards, so the recorded sequence must be non-decreasing and end at the
/// whole-blob size.
#[tokio::test]
async fn progress_positions_are_monotonic_across_lanes() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let total = src_a.total_bytes();
    let (store, _dir) = fresh_store(root, total);

    let samples: Arc<Mutex<Vec<(u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));
    let cb_samples = Arc::clone(&samples);
    let on_progress: Box<crate::ProgressCallback> = Box::new(move |received, expected| {
        if let Ok(mut s) = cb_samples.lock() {
            s.push((received, expected));
        }
    });

    let provider = StaticSources::new(vec![
        candidate(src_a, ledger_a, 0xA1, None),
        candidate(src_b, ledger_b, 0xB2, None),
    ])?;
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            on_progress: Some(&on_progress),
            ..Knobs::lanes(4)
        },
    )
    .await?;

    let samples = samples.lock().expect("samples lock").clone();
    assert!(
        !samples.is_empty(),
        "progress callback must fire at least once"
    );
    // The bar can never move backwards: every reported position is >= the one
    // before it, against a stable whole-blob total.
    let mut prev = 0u64;
    for (received, expected) in &samples {
        assert_eq!(
            *expected, total,
            "the progress total must be the whole-blob size"
        );
        assert!(
            *received >= prev,
            "progress regressed: {received} after {prev}: the bar jumped backwards"
        );
        assert!(
            *received <= total,
            "progress overshot the blob size: {received} > {total}"
        );
        prev = *received;
    }
    // And it reaches the whole blob by the end.
    assert_eq!(
        prev, total,
        "the final reported position must reach the blob size"
    );
    Ok(())
}

/// A resumed fetch surfaces the already-present base on the bar BEFORE any
/// lane opens a leg: the first reported position is the held prefix's
/// content length, not `0`.
#[tokio::test]
async fn resume_base_is_reported_before_the_first_chunk() -> anyhow::Result<()> {
    use decdn_bao_range::{CHUNK_GROUP_BYTES, align_range};

    let total = 8 * CHUNK_GROUP_BYTES;
    let data = blob(total as usize);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, _dir) = fresh_store(root, total);

    // Seed a two-group prefix through the real verified ingest path, using a
    // throwaway source so the lane sources' opened-byte logs stay clean.
    let held = align_range(0, 2 * CHUNK_GROUP_BYTES, total).expect("align held");
    let seed = ScriptedSource::new(data.clone())?;
    let (h, reader) = seed.open(root, held.clone()).await?;
    store
        .ingest_stream(&held, reader, None, h.total_bytes)
        .await?;
    let base_present = ranges_content_len(&store.present_ranges().await?, total);
    assert_eq!(
        base_present,
        2 * CHUNK_GROUP_BYTES,
        "scenario: two groups held"
    );

    let samples: Arc<Mutex<Vec<(u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));
    let cb_samples = Arc::clone(&samples);
    let on_progress: Box<crate::ProgressCallback> = Box::new(move |received, expected| {
        if let Ok(mut s) = cb_samples.lock() {
            s.push((received, expected));
        }
    });

    let provider = StaticSources::new(vec![
        candidate(src_a, ledger_a, 0xA1, None),
        candidate(src_b, ledger_b, 0xB2, None),
    ])?;
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            on_progress: Some(&on_progress),
            ..Knobs::lanes(4)
        },
    )
    .await?;

    let samples = samples.lock().expect("samples lock").clone();
    let first = *samples.first().expect("at least one progress sample");
    assert_eq!(
        first,
        (base_present, total),
        "the first reported position must be the resume base, emitted before \
         any lane opens a leg"
    );
    Ok(())
}

/// Fan-out geometry (#1506): a large multi-block gap across N full holders
/// seeds ~N contiguous spans (one per holder), never `blocks × N`. Every
/// holder still contributes.
///
/// The check reads each holder's FIRST open, which is its seeded span: every
/// worker picks from `pending` before any worker can finish. Later opens are
/// tail steals and requeues, whose count depends on how the lanes interleave.
#[tokio::test]
async fn large_multi_block_gap_seeds_about_one_span_per_holder() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_c = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let src_c = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_c));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_a.clone(), ledger_a, 0xA1, None),
        candidate(src_b.clone(), ledger_b, 0xB2, None),
        candidate(src_c.clone(), ledger_c, 0xC3, None),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;
    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical across the fan-out"
    );
    // N = 3 spans of 64 MiB, one per holder.
    for (name, src) in [("a", &src_a), ("b", &src_b), ("c", &src_c)] {
        let first = src.opened_ranges().first().copied();
        assert!(
            first.is_some_and(|(_, len)| len >= total / 4),
            "fan-out seeds ~N contiguous spans, not blocks × N: holder {name}'s \
             first open is {first:?} of a {total}-byte blob"
        );
    }
    assert!(
        src_a.opened_bytes() > 0 && src_b.opened_bytes() > 0 && src_c.opened_bytes() > 0,
        "every holder contributes: a={} b={} c={}",
        src_a.opened_bytes(),
        src_b.opened_bytes(),
        src_c.opened_bytes()
    );
    Ok(())
}

/// Build a `Coverage` sized for `n` discovery blocks with exactly `blocks`
/// covered: the same shorthand `coverage_plan`'s own tests use.
fn cov(n: u64, blocks: &[u64]) -> Coverage {
    Coverage::from_ranges(blocks.iter().map(|&b| b..b + 1)).intersection(&Coverage::full(n))
}

/// A lane's coverage logs as inclusive block runs, a lone block as itself.
#[test]
fn coverage_logs_as_block_runs() {
    assert_eq!(
        super::block_runs(&cov(70, &[0, 1, 2, 5, 42, 43, 67])),
        "0-2,5,42-43,67"
    );
    assert_eq!(super::block_runs(&cov(4, &[])), "none");
    assert_eq!(super::block_runs(&Coverage::full(3)), "0-2");
}

/// Disjoint coverage (#1506): source A holds only discovery block 0, source
/// B holds only block 1. Every byte range A opens falls inside block 0 and
/// every range B opens falls inside block 1: neither is EVER handed the
/// other's block.
#[tokio::test]
async fn disjoint_coverage_routes_each_block_to_its_only_coverer() -> anyhow::Result<()> {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);

    let n = num_blocks(total);
    let provider = StaticSources::new(vec![
        candidate(src_a.clone(), ledger_a, 0xA1, Some(cov(n, &[0]))),
        candidate(src_b.clone(), ledger_b, 0xB2, Some(cov(n, &[1]))),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical from two disjoint-coverage sources"
    );

    assert!(
        src_a
            .opened_ranges()
            .iter()
            .all(|&(s, l)| s + l <= DISCOVERY_BLOCK_BYTES),
        "source A covers only block 0 and must never be opened past it: {:?}",
        src_a.opened_ranges()
    );
    assert!(
        src_b
            .opened_ranges()
            .iter()
            .all(|&(s, _)| s >= DISCOVERY_BLOCK_BYTES),
        "source B covers only block 1 and must never be opened before it: {:?}",
        src_b.opened_ranges()
    );
    assert!(src_a.opened_bytes() > 0, "A must have served block 0");
    assert!(src_b.opened_bytes() > 0, "B must have served block 1");
    Ok(())
}

/// A third, all-ones holder serves the one block neither of the two
/// partial holders covers (#1506). A holds only block 0, B holds only
/// block 1, and only O (full coverage) can serve block 2, so O, and only O,
/// opens bytes in block 2.
#[tokio::test]
async fn a_block_only_the_all_ones_source_covers_is_served_by_it() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_o = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let src_o = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_o));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);

    let n = num_blocks(total);
    let provider = StaticSources::new(vec![
        candidate(src_a.clone(), ledger_a, 0xA1, Some(cov(n, &[0]))),
        candidate(src_b.clone(), ledger_b, 0xB2, Some(cov(n, &[1]))),
        candidate(src_o.clone(), ledger_o, 0xC3, Some(Coverage::full(n))),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical with a partial-coverage trio"
    );

    let block2_start = 2 * DISCOVERY_BLOCK_BYTES;
    assert!(
        src_o
            .opened_ranges()
            .iter()
            .any(|&(s, l)| s < total && s + l > block2_start),
        "only O covers block 2, so O must be the one that opened it: {:?}",
        src_o.opened_ranges()
    );
    assert!(
        src_a.opened_ranges().iter().all(|&(s, _)| s < block2_start),
        "A does not cover block 2 and must never open into it: {:?}",
        src_a.opened_ranges()
    );
    assert!(
        src_b.opened_ranges().iter().all(|&(s, _)| s < block2_start),
        "B does not cover block 2 and must never open into it: {:?}",
        src_b.opened_ranges()
    );
    Ok(())
}

/// Coverage-constrained steal (#1506): a fast source that covers ONLY
/// block 0 finishes its own segment quickly, while the block-1-only holder
/// is slow to start. The only range left in flight (block 1) is outside the
/// fast source's coverage, so it PARKS instead of stealing work it cannot
/// serve. The slow source still finishes block 1 on its own.
#[tokio::test]
async fn coverage_constrained_steal_parks_instead_of_taking_uncoverable_work() -> anyhow::Result<()>
{
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let ledger_fast = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_slow = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_fast = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_fast));
    // Every leg the slow source opens stalls before its first byte, giving
    // the fast source (block 0 only) time to finish and attempt a steal.
    let src_slow = ScriptedSource::new(data.clone())?
        .slow_to_start(Duration::from_millis(200))
        .paying(Arc::clone(&ledger_slow));
    let root = src_fast.root();
    let (store, dir) = fresh_store(root, total);

    let n = num_blocks(total);
    let provider = StaticSources::new(vec![
        candidate(src_fast.clone(), ledger_fast, 0xA1, Some(cov(n, &[0]))),
        candidate(src_slow.clone(), ledger_slow, 0xB2, Some(cov(n, &[1]))),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        2,
        None,
    )
    .await?;

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical despite the fast source finding nothing to steal"
    );

    assert!(
        src_fast
            .opened_ranges()
            .iter()
            .all(|&(s, l)| s + l <= DISCOVERY_BLOCK_BYTES),
        "the fast source covers only block 0 and must never open past it: it must \
         have parked rather than stolen block 1: {:?}",
        src_fast.opened_ranges()
    );
    assert!(
        src_slow.opened_bytes() > 0,
        "the slow source must still have served its own block 1"
    );
    Ok(())
}

#[tokio::test]
async fn one_source_below_two_holders_still_completes() -> anyhow::Result<()> {
    // With a single source the loop degrades to one segment, no steal, and
    // still assembles the whole blob byte-identical.
    let data = blob(20 * 1024 * 1024);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger));
    let root = src.root();
    let total = src.total_bytes();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(src.clone(), ledger, 0xA1, None)])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;

    store.finalize().await?;

    let got = std::fs::read(dir.path().join("b"))?;
    assert_eq!(got, data, "single-source assembly is byte-identical");
    // The lone source opened exactly the whole blob (one segment, no steal,
    // no re-fetch).
    assert_eq!(
        src.opened_bytes(),
        data.len() as u64,
        "one source, one segment: exactly the blob's bytes opened once"
    );
    Ok(())
}

/// Fault reassignment: `src_a` faults after ~8 MiB of its segment;
/// `src_b` holds the whole blob and covers the reassigned remainder. The
/// blob still assembles byte-identical, and the faulted source's verified
/// prefix is NOT refetched (the remainder alone is reassigned).
#[tokio::test(start_paused = true)]
async fn faulted_source_tail_is_reassigned_and_fetch_completes() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    // src_a returns an `Err` after 8 MiB of wire on any range longer than
    // that; its 32 MiB initial segment therefore delivers only a ~8 MiB
    // prefix then faults. This is the `fill_gap`-error arm, NOT the stall
    // watchdog. src_b is healthy.
    let src_a = ScriptedSource::new(data.clone())?
        .with_fault_after(8 * 1024 * 1024, || anyhow::anyhow!("scripted fault"))
        .paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let total = src_a.total_bytes();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_a.clone(), ledger_a, 0xA1, None),
        candidate(src_b.clone(), ledger_b, 0xB2, None),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical after reassignment"
    );

    // src_a opened its 32 MiB segment but delivered only its pre-fault prefix.
    assert!(
        src_a.opened_bytes() >= 8 * 1024 * 1024,
        "src_a opened its segment: {}",
        src_a.opened_bytes()
    );
    assert!(
        src_a.delivered_bytes() < 32 * 1024 * 1024,
        "src_a faulted, so it did NOT deliver its whole segment: {}",
        src_a.delivered_bytes()
    );
    assert!(
        src_b.opened_bytes() > 0,
        "src_b covered the reassigned tail"
    );
    // No wholesale refetch: the two together delivered about the blob size,
    // not the blob plus a re-pulled 32 MiB segment.
    let total_delivered = src_a.delivered_bytes() + src_b.delivered_bytes();
    assert!(
        total_delivered <= total + 8 * 1024 * 1024,
        "verified bytes must not be refetched: delivered {total_delivered} for a \
         {total}-byte blob"
    );
    Ok(())
}

/// A lane whose paced draws leave gaps shorter than the lane watchdog, and
/// that reports no progress callback, is never reassigned: the watchdog
/// judges the verified bytes `fill_gap` counts as each leaf lands, not the
/// store's 4 MiB checkpoints (#2209). Each wait here (the first read, then a
/// pause after 1 MiB) is half the watchdog, and the first watchdog sample
/// falls while bytes are still missing.
#[tokio::test(start_paused = true)]
async fn a_lane_pausing_under_the_deadline_is_not_reassigned() -> anyhow::Result<()> {
    let data = blob(16 * 1024 * 1024);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(data.clone())?
        .slow_to_start(LANE_WATCHDOG / 2)
        .stall_after(1024 * 1024, LANE_WATCHDOG / 2)
        .paying(Arc::clone(&ledger));
    let root = src.root();
    let total = src.total_bytes();
    let (store, dir) = fresh_store(root, total);
    let health: Arc<PeerHealth> = Arc::default();
    let provider = StaticSources::new(vec![candidate(src, ledger, 0xA1, None)])?;
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            health: Arc::clone(&health),
            ..Knobs::lanes(4)
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(
        health.health(Address::repeat_byte(0xA1)),
        Health::Healthy { streak: 0 },
        "the lane never tripped the watchdog"
    );
    Ok(())
}

/// Stamps the moment it drops, so a test can see when a lane let go of it.
struct DropStamp(Arc<Mutex<Option<std::time::Instant>>>);

impl Drop for DropStamp {
    fn drop(&mut self) {
        if let Ok(mut at) = self.0.lock() {
            *at = Some(std::time::Instant::now());
        }
    }
}

/// Every started lane's lease, the faulted lane's included, is held until
/// the acquire returns and released by then, for lanes without a
/// [`super::LaneWiden`]: such a lane has no way to take a stream back.
#[tokio::test(start_paused = true)]
async fn every_lease_is_released_when_acquire_returns() -> anyhow::Result<()> {
    let data = blob(16 * 1024 * 1024);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?
        .with_fault_after(1024 * 1024, || anyhow::anyhow!("scripted fault"))
        .paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let total = src_a.total_bytes();
    let (store, _dir) = fresh_store(root, total);
    let dropped_a = Arc::new(Mutex::new(None));
    let dropped_b = Arc::new(Mutex::new(None));
    let mut lane_a = candidate(src_a.clone(), ledger_a, 0xA1, None);
    lane_a.lease = LaneLease::new(DropStamp(Arc::clone(&dropped_a)));
    let mut lane_b = candidate(src_b.clone(), ledger_b, 0xB2, None);
    lane_b.lease = LaneLease::new(DropStamp(Arc::clone(&dropped_b)));
    let provider = StaticSources::new(vec![lane_a, lane_b])?;
    // Past 12 MiB of the 16 MiB blob, lane a (which faults 1 MiB into every
    // open) has faulted; its lease must still be held.
    let a_released_mid_fetch: Arc<Mutex<Vec<bool>>> = Arc::default();
    let on_progress = {
        let seen = Arc::clone(&a_released_mid_fetch);
        let dropped_a = Arc::clone(&dropped_a);
        move |position: u64, _total: u64| {
            if position >= 12 * 1024 * 1024
                && let (Ok(mut seen), Ok(at)) = (seen.lock(), dropped_a.lock())
            {
                seen.push(at.is_some());
            }
        }
    };
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            on_progress: Some(&on_progress),
            ..Knobs::lanes(4)
        },
    )
    .await?;
    let ended = std::time::Instant::now();
    let seen = a_released_mid_fetch.lock().expect("seen lock").clone();
    assert!(!seen.is_empty(), "progress passed lane a's fault point");
    assert!(
        seen.iter().all(|released| !released),
        "the faulted lane's lease is held until the acquire returns"
    );
    assert!(
        src_a.delivered_bytes() > 0 && src_a.delivered_bytes() < total,
        "lane a delivered a prefix and faulted"
    );
    let at_a = dropped_a
        .lock()
        .expect("stamp lock")
        .expect("lane a let go");
    let at_b = dropped_b
        .lock()
        .expect("stamp lock")
        .expect("lane b let go");
    assert!(
        at_a <= ended && at_b <= ended,
        "both lanes let go before the acquire returns"
    );
    assert!(
        src_b.delivered_bytes() > src_a.delivered_bytes(),
        "lane b fetched the reassigned tail after lane a faulted"
    );
    Ok(())
}

/// An acquire that its caller drops releases each lane's lease with it
/// rather than leaving it held for the caller.
#[tokio::test]
async fn a_dropped_acquire_releases_every_lease() -> anyhow::Result<()> {
    let data = blob(8 * 1024 * 1024);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(data)?
        .stall_after(0, Duration::from_hours(1))
        .paying(Arc::clone(&ledger));
    let root = src.root();
    let total = src.total_bytes();
    let (store, _dir) = fresh_store(root, total);
    let dropped = Arc::new(Mutex::new(None));
    let mut lane = candidate(src, ledger, 0xA1, None);
    lane.lease = LaneLease::new(DropStamp(Arc::clone(&dropped)));
    let provider = StaticSources::new(vec![lane])?;
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let fetch = run_acquire(&store, &provider, root, total, &pacer, &funder, 4, None);
    tokio::select! {
        fetched = fetch => panic!("a wedged lane cannot finish: {fetched:?}"),
        () = tokio::time::sleep(Duration::from_millis(50)) => {}
    }
    assert!(
        dropped.lock().expect("stamp lock").is_some(),
        "the dropped acquire's lease is released"
    );
    Ok(())
}

/// A parked lane keeps every `pending` entry: a cooling lane may return,
/// and a rediscovered holder may cover what no live lane does.
#[test]
fn park_keeps_every_pending_entry() -> anyhow::Result<()> {
    use std::collections::VecDeque;

    use decdn_bao_range::align_range;

    use super::Work;

    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let in_block0 = align_range(0, 1, total)?;
    let in_block1 = align_range(DISCOVERY_BLOCK_BYTES, 1, total)?;
    let mut work = Work::new(VecDeque::from(vec![in_block0, in_block1]), [0; 32], false);
    let a = work.add_lane(Some(cov(2, &[0])), total);
    let b = work.add_lane(Some(cov(2, &[1])), total);

    work.park(a);
    work.park(b);
    let starts: Vec<u64> = work
        .pending
        .iter()
        .map(decdn_bao_range::AlignedRange::fetch_start)
        .collect();
    assert_eq!(
        starts,
        vec![0, DISCOVERY_BLOCK_BYTES],
        "every entry stays queued"
    );
    assert!(work.uncovered(total), "no running lane covers the queue");
    work.revive(a);
    assert!(work.uncovered(total), "block 1 still has no running lane");
    work.revive(b);
    assert!(!work.uncovered(total));
    Ok(())
}

/// A work-state with three lanes over one discovery block: lane 0 holds
/// the whole block, lanes 1 and 2 hold nothing.
fn one_victim_work(total: u64, coverage: &Coverage) -> super::Work {
    use std::collections::VecDeque;

    use super::{Unit, Work};

    Work {
        pending: VecDeque::new(),
        in_flight: vec![Some((0, total)), None, None],
        live: (0..3).map(|_| Arc::new(Unit::new())).collect(),
        rates: vec![None; 3],
        paces: (0..3).map(|_| super::LanePace::default()).collect(),
        counted: vec![(Duration::ZERO, 0); 3],
        alive: vec![true, true, true],
        coverage: vec![coverage.clone(), coverage.clone(), coverage.clone()],
        measured: vec![true; 3],
        lane_of: (0..3).collect(),
        extra: vec![false; 3],
        providers: vec![None; 3],
        no_uncovered: vec![false; 3],
        last_resort: vec![false; 3],
        held: vec![false; 3],
        front_first: false,
        hash: [0; 32],
    }
}

/// A steal trims the victim and lowers the victim's end to the split, under
/// one lock: the victim keeps its open stream and stops there. A second
/// steal lowers the end again.
#[tokio::test]
async fn a_steal_lowers_the_victims_end() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = DISCOVERY_BLOCK_BYTES;
    let coverage = cov(1, &[0]);
    // Nothing is present: every byte in flight is missing.
    let all = [(0, total)];
    let end = |w: &super::Work, slot: usize| {
        w.live
            .get(slot)
            .map_or(u64::MAX, |unit| unit.stop_at.load(Ordering::Acquire))
    };
    // The slot whose range ends where a stolen tail starts.
    let victim_of = |w: &super::Work, split: u64| {
        (0..w.in_flight.len()).find(|&slot| {
            w.in_flight
                .get(slot)
                .copied()
                .flatten()
                .is_some_and(|(start, len)| start + len == split)
        })
    };

    let mut work = one_victim_work(total, &coverage);
    let first = work
        .pick(1, total, &coverage, true, &all)?
        .ok_or_else(|| anyhow::anyhow!("worker 1 must steal worker 0's tail"))?;
    let split = first.range.fetch_start();
    assert_eq!(work.in_flight.first().copied().flatten(), Some((0, split)));
    assert_eq!(end(&work, 0), split, "the victim must stop at the split");
    assert_eq!(
        first.unit.stop_at.load(Ordering::Acquire),
        u64::MAX,
        "the stealer's own end is not lowered"
    );

    // A second freed lane steals from one of the two: that victim's end
    // drops to the new split.
    let second = work
        .pick(2, total, &coverage, true, &all)?
        .ok_or_else(|| anyhow::anyhow!("worker 2 must steal again"))?;
    let split = second.range.fetch_start();
    let victim = victim_of(&work, split)
        .ok_or_else(|| anyhow::anyhow!("the second steal trims a victim"))?;
    assert_eq!(end(&work, victim), split);
    Ok(())
}

/// A victim's received prefix counts as delivered: the split lies past its
/// verified frontier even when the store has not made those bytes durable,
/// so the stealer never takes bytes the victim already received.
#[tokio::test]
async fn a_steal_splits_past_the_victims_received_frontier() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = DISCOVERY_BLOCK_BYTES;
    let coverage = cov(1, &[0]);
    let all = [(0, total)];
    let mut work = one_victim_work(total, &coverage);
    // The victim received three quarters of its range; none of it is
    // durable yet.
    let frontier = total / 4 * 3;
    if let Some(unit) = work.live.first() {
        unit.progress.frontier.store(frontier, Ordering::Release);
    }
    let picked = work
        .pick(1, total, &coverage, true, &all)?
        .ok_or_else(|| anyhow::anyhow!("worker 1 must steal"))?;
    // No rates: the victim keeps half of what it has not received.
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let want = (frontier + (total - frontier) / 2) / group * group;
    assert_eq!(picked.range.fetch_start(), want);
    assert!(picked.range.fetch_start() > frontier);
    Ok(())
}

/// A unit's rate counts from its first verified byte and leaves out the
/// time it spent parked on the consumer: a slow open, a cold first byte,
/// or the consumer's pace does not read as a slow source.
#[tokio::test(start_paused = true)]
async fn a_units_rate_runs_from_its_first_byte_and_skips_parked_time() {
    use std::sync::atomic::Ordering;

    let unit = super::Unit::new();
    // 5 s to the first byte: no rate before it.
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(unit.rate(), None);
    unit.progress
        .first_byte
        .get_or_init(tokio::time::Instant::now);
    tokio::time::advance(Duration::from_secs(1)).await;
    unit.progress.verified.store(10 * MIB, Ordering::Relaxed);
    assert_eq!(
        unit.rate(),
        Some(10 * MIB),
        "the open stays out of the rate"
    );
    // 3 s parked on the consumer, then 1 s more streaming 10 MiB.
    tokio::time::advance(Duration::from_secs(3)).await;
    unit.clock().paused = Duration::from_secs(3);
    tokio::time::advance(Duration::from_secs(1)).await;
    unit.progress.verified.store(20 * MIB, Ordering::Relaxed);
    assert_eq!(
        unit.rate(),
        Some(10 * MIB),
        "parked time stays out of the rate"
    );
}

/// A fast stealer takes a share of the victim's missing remainder in
/// proportion to the two rates, so a slower victim keeps only what it can
/// fetch while the stealer fetches the rest.
#[tokio::test(start_paused = true)]
async fn a_steal_splits_by_the_two_lanes_rates() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = DISCOVERY_BLOCK_BYTES;
    let coverage = cov(1, &[0]);
    let all = [(0, total)];
    let mut work = one_victim_work(total, &coverage);
    // The victim verified 1 MiB in the second after its first byte; the
    // stealer ran its last unit at 3 MiB/s.
    if let Some(unit) = work.live.first() {
        unit.progress
            .first_byte
            .get_or_init(tokio::time::Instant::now);
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    if let Some(unit) = work.live.first() {
        unit.progress.verified.store(1024 * 1024, Ordering::Relaxed);
    }
    work.record_rate(1, Some(3 * 1024 * 1024));

    let picked = work
        .pick(1, total, &coverage, true, &all)?
        .ok_or_else(|| anyhow::anyhow!("worker 1 must steal"))?;
    // The victim keeps a quarter of the block, rounded down to a group.
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    assert_eq!(picked.range.fetch_start(), (total / 4) / group * group);
    assert_eq!(picked.range.fetch_end(), total);
    Ok(())
}

/// #2303: a lane that covers only the tail blocks of a busy lane's range
/// steals inside those blocks. A lane whose coverage misses the range's
/// last block finds no work there and takes nothing.
#[tokio::test]
async fn a_partial_holder_steals_the_covered_tail_of_a_busy_leg() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let mut work = one_victim_work(total, &cov(3, &[0, 1, 2]));
    let all = [(0, total)];

    let front_only = cov(3, &[0, 1]);
    assert!(!work.has_work_for(None, &front_only, total, false));
    assert!(work.pick(2, total, &front_only, true, &all)?.is_none());

    let tail_only = cov(3, &[1, 2]);
    assert!(work.has_work_for(None, &tail_only, total, false));
    let picked = work
        .pick(1, total, &tail_only, true, &all)?
        .ok_or_else(|| anyhow::anyhow!("worker 1 covers the victim's tail and must steal"))?;
    // No rates: the victim keeps half, which lies inside block 1.
    assert_eq!(picked.range.fetch_start(), total / 2);
    assert_eq!(picked.range.fetch_end(), total);
    assert_eq!(
        work.in_flight.first().copied().flatten(),
        Some((0, total / 2))
    );
    Ok(())
}

/// A three-block work-state for #2348's slow-victim steal: lane 0 runs
/// the whole blob at `victim_mib_s` MiB/s over `over` since its first
/// byte, its frontier at what it verified; lane 1 covers blocks 0 and 1
/// only, so it does not cover the victim range's last block, and
/// ran its last unit at `stealer_mib_s` MiB/s. Returns the work-state,
/// the stealer's coverage and the victim's frontier.
async fn slow_victim_work(
    victim_mib_s: u64,
    over: Duration,
    stealer_mib_s: Option<u64>,
) -> (super::Work, Coverage, u64) {
    use std::sync::atomic::Ordering;

    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let mut work = one_victim_work(total, &cov(3, &[0, 1, 2]));
    let verified = victim_mib_s * MIB * over.as_secs();
    if let Some(unit) = work.live.first() {
        unit.progress
            .first_byte
            .get_or_init(tokio::time::Instant::now);
    }
    tokio::time::advance(over).await;
    if let Some(unit) = work.live.first() {
        unit.progress.verified.store(verified, Ordering::Relaxed);
        unit.progress.frontier.store(verified, Ordering::Release);
    }
    if let (Some(rate), Some(pace)) = (stealer_mib_s, work.paces.get_mut(1)) {
        (pace.time, pace.bytes) = (Duration::from_secs(1), rate * MIB);
    }
    (work, cov(3, &[0, 1]), verified)
}

/// #2348: a lane that covers no block of a busy range's covered suffix
/// takes that range's whole remainder when the range's lane runs at a
/// quarter of its rate or less. The victim is trimmed to what it verified,
/// stops there, and ends as too slow; and the tail is marked uncovered, for
/// the stealer's node to serve by pull-through.
#[tokio::test(start_paused = true)]
async fn a_slow_victim_outside_the_covered_suffix_is_stolen_by_pull_through() -> anyhow::Result<()>
{
    use std::sync::atomic::Ordering;

    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    let missing = [(frontier, total - frontier)];
    assert!(
        !work.has_work_for(None, &stealer, total, true),
        "a lane that is not running has no rate, so it starts on no slow victim"
    );
    assert!(work.steal_due(1, total, &stealer, &missing)?);
    let picked = work
        .pick(1, total, &stealer, true, &missing)?
        .ok_or_else(|| anyhow::anyhow!("worker 1 must steal the slow victim's tail"))?;
    assert!(
        picked.uncovered,
        "the tail lies outside the stealer's coverage"
    );
    assert_eq!(picked.range.fetch_end(), total);
    assert_eq!(
        picked.range.fetch_start(),
        frontier,
        "the victim keeps none"
    );
    let split = picked.range.fetch_start();
    assert_eq!(work.in_flight.first().copied().flatten(), Some((0, split)));
    assert_eq!(
        work.live
            .first()
            .map(|unit| unit.stop_at.load(Ordering::Acquire)),
        Some(split),
        "the victim stops at the split"
    );
    assert!(work.gave_way(0), "and its lane ends");
    assert!(
        work.past_frontier(0, total).is_none(),
        "nothing of it is left to take"
    );
    Ok(())
}

/// #2348: a lane barred from pull-through steals no slow victim's tail
/// outside its coverage.
#[tokio::test(start_paused = true)]
async fn a_barred_lane_does_not_steal_a_slow_victim() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    let missing = [(frontier, total - frontier)];
    work.set_no_uncovered(1, true);
    assert!(!work.steal_due(1, total, &stealer, &missing)?);
    assert!(work.pick(1, total, &stealer, true, &missing)?.is_none());
    Ok(())
}

/// #2348: a victim is slow only at [`super::SLOW_SOURCE_FACTOR`] times
/// slower than the stealer or more, over at least
/// [`crate::pace::PACE_WINDOW`] of rate, and only against a stealer
/// with a rate.
#[tokio::test(start_paused = true)]
async fn a_slow_victim_steal_needs_the_rate_gap_and_the_evidence() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let steals = |work: &mut super::Work, stealer: &Coverage, frontier: u64| {
        work.pick(1, total, stealer, true, &[(frontier, total - frontier)])
            .map(|p| p.is_some())
    };
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(40), Some(2)).await;
    assert!(
        !steals(&mut work, &stealer, frontier)?,
        "a 2x gap is no slow victim"
    );
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(40), Some(4)).await;
    assert!(steals(&mut work, &stealer, frontier)?, "a 4x gap is one");
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(20), Some(8)).await;
    assert!(
        !steals(&mut work, &stealer, frontier)?,
        "20 s of rate is too little evidence"
    );
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(40), None).await;
    assert!(
        !steals(&mut work, &stealer, frontier)?,
        "a stealer with no rate has nothing to compare"
    );
    Ok(())
}

/// #2348: a victim parked on the consumer now does not read as slow. Its
/// park in progress stays out of its rate's active time, as an ended park
/// does, so a long park does not stretch a short rate into evidence.
#[tokio::test(start_paused = true)]
async fn a_victim_parked_on_the_consumer_now_is_not_a_slow_victim() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    // 10 MiB/s for 5 s, then parked on the consumer for 60 s and counting.
    let (mut work, stealer, frontier) = slow_victim_work(10, Duration::from_secs(5), Some(8)).await;
    if let Some(unit) = work.live.first() {
        unit.stop_clock();
    }
    tokio::time::advance(Duration::from_mins(1)).await;
    let pace = work.lane_pace(0);
    assert_eq!(
        pace.map(|pace| (pace.bytes_per_sec, pace.over)),
        Some((10 * MIB, Duration::from_secs(5))),
        "the open park stays out of the rate"
    );
    let missing = [(frontier, total - frontier)];
    assert!(!work.steal_due(1, total, &stealer, &missing)?);
    assert!(work.pick(1, total, &stealer, true, &missing)?.is_none());
    Ok(())
}

/// #2348: a lane never counts its own extra worker as a slow victim: the
/// two share one node and one path.
#[tokio::test(start_paused = true)]
async fn a_lane_does_not_steal_from_its_own_extra_as_a_slow_victim() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    // Slot 0 is now lane 1's extra worker.
    if let Some(lane) = work.lane_of.first_mut() {
        *lane = 1;
    }
    if let Some(extra) = work.extra.first_mut() {
        *extra = true;
    }
    let missing = [(frontier, total - frontier)];
    assert!(work.pick(1, total, &stealer, true, &missing)?.is_none());
    Ok(())
}

/// A lane that waits for the consumer now is not slow, whatever it did before:
/// the consumer does not wait for it.
#[tokio::test(start_paused = true)]
async fn a_slow_victim_parked_on_the_consumer_now_keeps_its_range() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let (mut work, stealer, frontier) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    if let Some(unit) = work.live.first() {
        unit.stop_clock();
    }
    let missing = [(frontier, total - frontier)];
    assert!(work.pick(1, total, &stealer, true, &missing)?.is_none());
    Ok(())
}

/// The victim verifies past a planned split before the trim: the tail starts
/// at what it verified, so no byte belongs to both lanes or to none. When it
/// verified the whole tail, nothing moves.
#[test]
fn a_trim_starts_the_tail_at_what_the_victim_verified() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = DISCOVERY_BLOCK_BYTES;
    for (verified, left) in [(MIB, 2 * MIB), (3 * MIB, 3 * MIB), (total, total)] {
        let mut work = one_victim_work(total, &cov(1, &[0]));
        if let Some(unit) = work.live.first() {
            unit.progress.frontier.store(verified, Ordering::SeqCst);
        }
        let tail = decdn_bao_range::align_range(2 * MIB, total - 2 * MIB, total)?;
        let moved = work.trim(0, tail, total)?;
        let moved = moved.map(|(tail, ..)| (tail.fetch_start(), tail.fetch_end()));
        assert_eq!(moved, (left < total).then_some((left, total)));
        assert_eq!(work.in_flight.first().copied().flatten(), Some((0, left)));
    }
    Ok(())
}

/// A source with two streams is judged on both together: two streams at an
/// eighth of the stealer's rate each are slow together, and a sibling at three
/// eighths lifts the source above a quarter.
#[tokio::test(start_paused = true)]
async fn a_source_is_slow_by_all_its_streams_together() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = 3 * DISCOVERY_BLOCK_BYTES;
    for (sibling_mib_s, slow) in [(1, true), (3, false)] {
        let (mut work, stealer, frontier) =
            slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
        // Slot 2 is an extra stream of lane 0.
        if let (Some(lane), Some(extra), Some(held)) = (
            work.lane_of.get_mut(2),
            work.extra.get_mut(2),
            work.in_flight.get_mut(2),
        ) {
            (*lane, *extra, *held) = (0, true, Some((2 * DISCOVERY_BLOCK_BYTES, MIB)));
        }
        if let (Some(own), Some(sibling)) = (work.live.first(), work.live.get(2)) {
            let first = own.progress.first_byte.get().copied();
            let _ = first.map(|at| sibling.progress.first_byte.set(at));
            let verified = sibling_mib_s * MIB * 40;
            sibling.progress.verified.store(verified, Ordering::Relaxed);
        }
        let missing = [(frontier, total - frontier)];
        let picked = work.pick(1, total, &stealer, true, &missing)?;
        assert_eq!(picked.is_some(), slow, "a sibling at {sibling_mib_s} MiB/s");
    }
    Ok(())
}

/// A source's speed counts the streams that ended within the window, for the
/// source that is judged and for the one that would take over alike.
#[tokio::test(start_paused = true)]
async fn a_source_keeps_the_speed_of_its_ended_streams() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = 3 * DISCOVERY_BLOCK_BYTES;
    // The lane whose extra stream ended, the stealer's speed without it, the
    // speed of that stream, the lane's speed with it, and whether the stealer
    // takes over.
    for (lane, stealer_mib_s, extra_mib_s, mib_s, takes) in
        [(0, Some(8), 3, 4, false), (1, None, 8, 8, true)]
    {
        let (mut work, stealer, frontier) =
            slow_victim_work(1, Duration::from_secs(40), stealer_mib_s).await;
        if let (Some(of), Some(extra)) = (work.lane_of.get_mut(2), work.extra.get_mut(2)) {
            (*of, *extra) = (lane, true);
        }
        if let (Some(victim), Some(sibling)) = (work.live.first(), work.live.get(2)) {
            let first = victim.progress.first_byte.get().copied();
            let _ = first.map(|at| sibling.progress.first_byte.set(at));
            let verified = extra_mib_s * MIB * 40;
            sibling.progress.verified.store(verified, Ordering::Relaxed);
        }
        work.end_unit(2);
        assert_eq!(work.source_rate(lane), Some(mib_s * MIB));
        let missing = [(frontier, total - frontier)];
        let picked = work.pick(1, total, &stealer, true, &missing)?;
        assert_eq!(picked.is_some(), takes, "lane {lane}");
    }
    Ok(())
}

/// A slow source that starts again in the same acquire is known to be slow: a
/// faster one takes over as soon as the slow one verified a byte of its new
/// range, with no second window.
#[tokio::test(start_paused = true)]
async fn a_slow_source_that_returns_is_known_to_be_slow() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 3 * B;
    let (mut work, stealer, _) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    work.end_unit(0);
    work.clear(0)?;
    work.park(0);
    tokio::time::advance(Duration::from_mins(5)).await;
    work.revive(0);
    work.pending
        .push_back(decdn_bao_range::align_range(2 * B, B, total)?);
    let all = [(0, total)];
    let again = work
        .pick(0, total, &cov(3, &[0, 1, 2]), false, &all)?
        .ok_or_else(|| anyhow::anyhow!("the slow lane takes the queued range"))?;
    assert!(work.pick(1, total, &stealer, true, &all)?.is_none());
    let progress = &again.unit.progress;
    let _ = progress.first_byte.set(tokio::time::Instant::now());
    progress.verified.store(MIB, Ordering::Relaxed);
    progress.frontier.store(2 * B + MIB, Ordering::SeqCst);
    let taken = work.pick(1, total, &stealer, true, &all)?;
    assert_eq!(taken.map(|p| p.range.fetch_start()), Some(2 * B + MIB));
    Ok(())
}

/// The speed a source has shown splits its new range before the first byte of
/// it: a slow source that returns gets a slow source's share, and no lane when
/// that share is too small for a stream.
#[tokio::test(start_paused = true)]
async fn a_range_with_no_byte_yet_splits_by_the_known_speed() -> anyhow::Result<()> {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let full = cov(3, &[0, 1, 2]);
    let (a, b) = (Address::repeat_byte(0xA1), Address::repeat_byte(0xB2));
    // What the faster source just took over, and what the slow one that returns
    // takes of it at a ninth of the two speeds.
    for (total, share) in [(3 * B, Some(B / 3)), (B / 2, None)] {
        let mut work = one_victim_work(total, &full);
        work.providers = vec![Some(a), Some(b), None];
        work.rates = vec![Some(8 * MIB), Some(MIB), None];
        for (pace, rate) in work.paces.iter_mut().zip([8, 1]) {
            (pace.time, pace.bytes) = (Duration::from_secs(40), 40 * rate * MIB);
        }
        let missing = [(0, total)];
        let taken = work.pick(1, total, &full, true, &missing)?;
        let len = taken.map(|picked| picked.range.fetch_len());
        let near = |len: u64| share.is_some_and(|share| len.abs_diff(share) < MIB);
        assert_eq!(len.is_some(), share.is_some(), "{len:?} of {total}");
        assert!(len.is_none_or(near), "{len:?} of {total}");
        work.clear(1)?;
        if share.is_none() {
            work.park(1);
            let source = ScriptedSource::new(vec![0; 1])?;
            let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
            let lanes = StaticSources::new(vec![candidate(source, ledger, 0xB2, None)])?;
            let back = holder_of(&lanes, 0xB2)?;
            let set = SourceSet::new(&lanes, [0; 32], Arc::default(), vec![back.clone()]);
            assert!(
                !super::has_work(&set, &work, &back, total),
                "no lane for a share it will not take"
            );
        }
    }
    Ok(())
}

/// A lane starts again to relieve a slow source of a remainder that is too
/// short to split, when it covers all of it.
#[tokio::test(start_paused = true)]
async fn a_lane_starts_again_to_relieve_a_slow_source_of_a_short_remainder() {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    for (rate, starts) in [(8, true), (2, false)] {
        let (mut work, _, frontier) =
            slow_victim_work(1, Duration::from_secs(40), Some(rate)).await;
        // 12 s of work is left at the slow source's speed.
        let end = frontier + 12 * MIB;
        work.in_flight = vec![Some((0, end)), None, None];
        if let Some(unit) = work.live.first() {
            unit.stop_at
                .store(end, std::sync::atomic::Ordering::Release);
        }
        let has = |slot, blocks: &[u64]| work.has_work_for(slot, &cov(3, blocks), total, false);
        assert_eq!(has(Some(1), &[0, 1, 2]), starts, "{rate} MiB/s");
        assert!(!has(Some(1), &[1]), "it does not cover the remainder");
        assert!(!has(None, &[0, 1, 2]), "its speed is not known");
    }
}

/// A source takes nothing over after a fault of its own until it completes a
/// range. One that holds a range under pacing, and waits for the consumer, may
/// not complete it for long: it may take over once it delivered
/// [`super::MIN_STOLEN`] since the fault.
#[tokio::test(start_paused = true)]
async fn a_source_takes_nothing_over_until_it_served_since_its_fault() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let (mut work, stealer, _) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    let takes = |work: &super::Work| -> anyhow::Result<bool> {
        let plan = work.plan_takeover(1, total, &stealer)?;
        Ok(plan.is_some())
    };
    assert!(takes(&work)?);
    work.set_broke(1, true);
    assert!(!takes(&work)?);
    work.set_broke(1, false);
    assert!(takes(&work)?);
    work.set_broke(1, true);
    for (more, may) in [(super::MIN_STOLEN - 1, false), (1, true)] {
        if let Some(pace) = work.paces.get_mut(1) {
            pace.bytes += more;
        }
        assert_eq!(takes(&work)?, may, "{more}");
    }
    Ok(())
}

/// A lane whose streams ran less than a second has no speed to speak of: a
/// range it ends then keeps its own rate for the next split. After that the
/// rate is never more than the speed the source has now.
#[tokio::test(start_paused = true)]
async fn a_short_range_keeps_its_own_rate() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = 3 * DISCOVERY_BLOCK_BYTES;
    for (millis, expected) in [(250, 128 * MIB), (2000, 16 * MIB)] {
        let mut work = one_victim_work(total, &cov(3, &[0, 1, 2]));
        if let Some(unit) = work.live.first() {
            let _ = unit.progress.first_byte.set(tokio::time::Instant::now());
            unit.progress.verified.store(32 * MIB, Ordering::Relaxed);
        }
        tokio::time::advance(Duration::from_millis(millis)).await;
        work.end_unit(0);
        assert_eq!(work.rates.first(), Some(&Some(expected)), "{millis} ms");
    }
    Ok(())
}

/// An origin that leaves the work to a node does not hide a queued range that
/// the node does not take: under pacing, a node that waits for the consumer
/// gives its range back only for one it covers.
#[tokio::test(start_paused = true)]
async fn an_origin_that_stands_aside_hides_no_stranded_range() -> anyhow::Result<()> {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 3 * B;
    let mut work = one_victim_work(total, &cov(3, &[0, 1, 2]));
    work.front_first = true;
    // The node holds block 2 and covers no other. The source that rests and the
    // origin wait with nothing.
    work.in_flight = vec![Some((2 * B, B)), None, None];
    if let Some(coverage) = work.coverage.first_mut() {
        *coverage = cov(3, &[2]);
    }
    work.held = vec![false, true, false];
    work.last_resort = vec![false, false, true];
    work.pending
        .push_back(decdn_bao_range::align_range(0, B, total)?);
    assert!(work.stands_aside(2) && work.stranded(total));
    // With no node in front of it, the origin takes the range.
    work.alive = vec![false, false, true];
    work.in_flight = vec![None; 3];
    assert!(!work.stranded(total));
    Ok(())
}

/// A worker under pacing that could take a slow lane's remainder takes a queued
/// range before it first, in front of a later one it covers better: the
/// consumer waits for the earliest byte.
#[tokio::test(start_paused = true)]
async fn an_earlier_queued_range_comes_before_a_takeover() -> anyhow::Result<()> {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 3 * B;
    let (mut work, _, _) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    work.front_first = true;
    // The slow lane holds block 1. Block 0 is queued, which no running lane
    // covers, and block 2, which the stealer covers.
    if let (Some(slot), Some(unit)) = (work.in_flight.first_mut(), work.live.first()) {
        *slot = Some((B, B));
        unit.progress
            .frontier
            .store(B + 40 * MIB, std::sync::atomic::Ordering::SeqCst);
    }
    for c in &mut work.coverage {
        *c = cov(3, &[2]);
    }
    for start in [2 * B, 0] {
        work.pending
            .push_back(decdn_bao_range::align_range(start, B, total)?);
    }
    let stealer = cov(3, &[2]);
    let all = [(0, total)];
    let mut order = Vec::new();
    for _ in 0..3 {
        let picked = work.pick(1, total, &stealer, true, &all)?;
        order.push(picked.map(|p| p.range.fetch_start()));
        work.clear(1)?;
    }
    assert_eq!(order, [Some(0), Some(B + 40 * MIB), Some(2 * B)]);
    Ok(())
}

/// A source with two streams gives way with both: what each has left goes back
/// in the queue, and both streams end. While one of them has verified nothing
/// of its range, the source is not judged.
#[tokio::test(start_paused = true)]
async fn a_source_gives_way_with_all_its_streams() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 3 * B;
    let (mut work, _, frontier) = slow_victim_work(1, Duration::from_secs(40), None).await;
    if let (Some(lane), Some(extra), Some(held), Some(own)) = (
        work.lane_of.get_mut(2),
        work.extra.get_mut(2),
        work.in_flight.get_mut(2),
        work.live.get(2),
    ) {
        (*lane, *extra, *held) = (0, true, Some((2 * B, B)));
        own.progress.frontier.store(2 * B, Ordering::SeqCst);
    }
    if let Some(slot) = work.in_flight.first_mut() {
        *slot = Some((0, 2 * B));
    }
    assert!(work.sole_runner(total).is_none(), "slot 2 verified nothing");
    if let Some(unit) = work.live.get(2) {
        unit.progress.frontier.store(2 * B + MIB, Ordering::SeqCst);
    }
    let slow = work
        .sole_runner(total)
        .ok_or_else(|| anyhow::anyhow!("lane 0 runs alone"))?;
    assert_eq!((slow.lane, slow.rate), (0, MIB));
    let why = super::SourceTooSlow::BelowTarget {
        rate: MIB,
        target: 2 * MIB,
    };
    let moved = work.give_way(slow, why, total)?;
    let queued: Vec<_> = work
        .pending
        .iter()
        .map(|seg| (seg.fetch_start(), seg.fetch_end()))
        .collect();
    assert_eq!(queued, [(frontier, 2 * B), (2 * B + MIB, total)]);
    assert_eq!(moved, work.queued());
    assert!(work.gave_way(0) && work.gave_way(2));
    Ok(())
}

/// A source that received its whole range before it gave way moves nothing,
/// and its worker does not end.
#[tokio::test(start_paused = true)]
async fn a_finished_range_does_not_give_way() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let (mut work, ..) = slow_victim_work(1, Duration::from_secs(40), None).await;
    let slow = work
        .sole_runner(total)
        .ok_or_else(|| anyhow::anyhow!("lane 0 runs alone"))?;
    if let Some(unit) = work.live.first() {
        unit.progress.frontier.store(total, Ordering::SeqCst);
    }
    let why = super::SourceTooSlow::BelowTarget { rate: 1, target: 2 };
    assert_eq!(work.give_way(slow, why, total)?, 0);
    assert!(work.pending.is_empty() && !work.gave_way(0));
    Ok(())
}

/// A unit whose remainder moved ends its lane as too slow, whether its leg
/// completed or was given back. A fault of its own stays, and so does the end
/// of a lane that did not give way.
#[test]
fn a_unit_that_gave_way_ends_its_lane_as_too_slow() {
    use super::{UnitOutcome, ended_too_slow};

    let why = super::SourceTooSlow::BelowTarget { rate: 1, target: 2 };
    let slow = |end: &Option<UnitOutcome>| match end {
        Some(UnitOutcome::Faulted(Some(err))) => err.is::<super::SourceTooSlow>(),
        _ => false,
    };
    for end in [
        None,
        Some(UnitOutcome::Completed),
        Some(UnitOutcome::Cancelled),
    ] {
        assert!(slow(&ended_too_slow(end, Some(why))));
    }
    let reset = UnitOutcome::Faulted(Some(anyhow::anyhow!("reset")));
    assert!(!slow(&ended_too_slow(Some(reset), Some(why))));
    assert!(matches!(
        ended_too_slow(Some(UnitOutcome::Faulted(None)), Some(why)),
        Some(UnitOutcome::Faulted(None))
    ));
    assert!(matches!(
        ended_too_slow(Some(UnitOutcome::Cancelled), None),
        Some(UnitOutcome::Cancelled)
    ));
}

/// The time a worker waits for the consumer stays out of its source's speed,
/// while the wait lasts, after it ends, and when it is dropped half way.
#[tokio::test(start_paused = true)]
async fn a_wait_for_the_consumer_is_no_time_of_the_source() {
    use crate::driver::{PacingWait, WaitReason};
    use std::sync::atomic::{AtomicBool, Ordering};

    /// A consumer that reads again after a minute.
    struct Minute;
    impl PacingWait for Minute {
        fn wait(
            &self,
            _observed: crate::pacer::DownstreamFrontier,
            _reason: WaitReason,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(tokio::time::sleep(Duration::from_mins(1)))
        }
    }

    let total = DISCOVERY_BLOCK_BYTES;
    let work = one_victim_work(total, &cov(1, &[0]));
    let Some(unit) = work.live.first() else {
        return;
    };
    let (parked, wake) = (AtomicBool::new(false), tokio::sync::Notify::new());
    let wait = super::ParkedWait {
        inner: &Minute,
        parked: &parked,
        parked_wake: &wake,
        unit,
    };
    let observed = crate::pacer::DownstreamFrontier {
        served_paid: 0,
        serve_demand: 0,
    };
    let _ = unit.progress.first_byte.set(tokio::time::Instant::now());
    let mut seconds = 0;
    for patience in [Duration::from_hours(1), Duration::from_secs(30)] {
        tokio::time::advance(Duration::from_secs(4)).await;
        seconds += 4;
        unit.progress
            .verified
            .store(seconds * MIB, Ordering::Relaxed);
        let waited = wait.wait(observed, WaitReason::WindowFull);
        let _ = tokio::time::timeout(patience, waited).await;
        assert!(unit.is_running());
        let pace = work.lane_pace(0);
        assert_eq!(
            pace.map(|pace| (pace.bytes_per_sec, pace.over)),
            Some((MIB, Duration::from_secs(seconds)))
        );
    }
}

/// A slow lane's remainder comes before a covered-suffix steal: the healthy
/// lane keeps its range, and no size floor holds the slow one's back.
#[tokio::test(start_paused = true)]
async fn a_slow_victim_comes_before_a_covered_suffix_steal() -> anyhow::Result<()> {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 3 * B;
    let (mut work, _, frontier) = slow_victim_work(1, Duration::from_secs(40), Some(8)).await;
    // Lane 0 (slow) holds 11 MiB past its frontier, 11 s of work; lane 2 holds
    // block 2, which the stealer covers.
    if let Some(slot) = work.in_flight.first_mut() {
        *slot = Some((0, frontier + 11 * MIB));
    }
    if let Some(slot) = work.in_flight.get_mut(2) {
        *slot = Some((2 * B, B));
    }
    let stealer = cov(3, &[2]);
    let missing = [(frontier, total - frontier)];
    let picked = work
        .pick(1, total, &stealer, true, &missing)?
        .ok_or_else(|| anyhow::anyhow!("worker 1 must take the slow lane's remainder"))?;
    assert!(picked.uncovered, "block 0 is outside its coverage");
    assert_eq!(picked.range.fetch_start(), frontier);
    assert_eq!(picked.range.fetch_len(), 11 * MIB);
    assert_eq!(
        work.in_flight.get(2).copied().flatten(),
        Some((2 * B, B)),
        "the healthy lane keeps its range"
    );
    Ok(())
}

/// #2303: a lane that covers only the last block of a busy lane's range
/// steals from that block's start when the split by rate lies before it,
/// past the split by rate when that lies inside it, and not at all when
/// the victim's remainder is below the floor.
#[tokio::test]
async fn a_tail_holder_steal_moves_the_split_into_its_covered_suffix() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 3 * B;
    let all = [(0, total)];
    let last_only = cov(3, &[2]);
    let steal_at = |frontier: u64| -> anyhow::Result<(super::Work, Option<super::Picked>)> {
        let mut work = one_victim_work(total, &cov(3, &[0, 1, 2]));
        if let Some(unit) = work.live.first() {
            unit.progress.frontier.store(frontier, Ordering::Release);
        }
        let picked = work.pick(1, total, &last_only, true, &all)?;
        Ok((work, picked))
    };

    // Frontier at 20 MiB: the even split (106 MiB) lies before block 2,
    // so the split moves to block 2 and the victim keeps blocks 0 and 1.
    let (work, picked) = steal_at(20 * MIB)?;
    let picked = picked.ok_or_else(|| anyhow::anyhow!("block 2 is stealable"))?;
    assert_eq!(picked.range.fetch_start(), 2 * B);
    assert_eq!(picked.range.fetch_end(), total);
    assert_eq!(work.in_flight.first().copied().flatten(), Some((0, 2 * B)));
    assert_eq!(
        work.live
            .first()
            .map(|unit| unit.stop_at.load(Ordering::Acquire)),
        Some(2 * B),
        "the victim stops its open stream at the moved split"
    );

    // Frontier at 160 MiB: the victim keeps half of the 32 MiB it misses.
    let (_, picked) = steal_at(160 * MIB)?;
    let picked = picked.ok_or_else(|| anyhow::anyhow!("32 MiB is stealable"))?;
    assert_eq!(picked.range.fetch_start(), 176 * MIB);

    // Frontier at 180 MiB: 12 MiB left is below the floor.
    let (work, picked) = steal_at(180 * MIB)?;
    assert!(picked.is_none());
    assert_eq!(work.in_flight.first().copied().flatten(), Some((0, total)));
    Ok(())
}

/// #2303: a holder that covers a busy range's last block counts as having
/// work only while that range's covered suffix has enough left to steal,
/// so a lane that could only park never takes a start slot.
#[tokio::test]
async fn a_tail_holder_has_work_only_while_its_covered_suffix_is_stealable() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 3 * B;
    let work = one_victim_work(total, &cov(3, &[0, 1, 2]));
    let last_only = cov(3, &[2]);
    assert!(work.has_work_for(None, &last_only, total, false));
    assert!(!work.has_work_for(None, &cov(3, &[0, 1]), total, false));
    // The victim received all but 12 MiB: below the floor, nothing to steal.
    if let Some(unit) = work.live.first() {
        unit.progress.frontier.store(180 * MIB, Ordering::Release);
    }
    assert!(!work.has_work_for(None, &last_only, total, false));
    assert!(
        !work.has_work_for(None, &cov(3, &[0, 1, 2]), total, false),
        "the floor holds for a full holder too"
    );
    Ok(())
}

/// THE double-pay test: a fast source and a held-back one over a 64 MiB
/// blob, arranged so a steal DEFINITELY fires: every leg of the slow source
/// waits before its first byte until the test sees the fast source open a
/// second range, which is the steal of the slow source's tail. The victim
/// stops at the split, so the stolen tail is fetched by exactly ONE
/// source, and total delivered ≈ the blob size.
#[tokio::test]
async fn forced_steal_does_not_double_fetch_the_stolen_tail() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    let total = data.len() as u64;
    let ledger_fast = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_slow = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_fast = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_fast));
    // The slow source delivers nothing until the gate opens, so the fast
    // source always finishes its own 32 MiB first and steals, whatever the
    // machine's speed.
    let (gate, gated) = tokio::sync::watch::channel(false);
    let src_slow = ScriptedSource::new(data.clone())?
        .gated_on(gated)
        .paying(Arc::clone(&ledger_slow));
    let root = src_fast.root();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_fast.clone(), ledger_fast, 0xA1, None),
        candidate(src_slow.clone(), ledger_slow, 0xB2, None),
    ])?;
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let fetch = run_acquire(&store, &provider, root, total, &pacer, &funder, 2, None);
    // Open the gate once the fast source has opened a second range: its
    // steal of the slow source's tail.
    let release = async {
        while src_fast.opened_ranges().len() < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        gate.send_replace(true);
    };
    let (fetched, ()) = tokio::time::timeout(
        Duration::from_mins(5),
        futures_util::future::join(fetch, release),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch or the steal never happened"))?;
    fetched?;

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical despite the forced steal"
    );

    // The steal fired: the fast source delivered strictly more than its own
    // 32 MiB initial segment (it took over the slow source's tail).
    assert!(
        src_fast.delivered_bytes() > 32 * 1024 * 1024,
        "the fast source must have stolen work beyond its own segment: fast={}",
        src_fast.delivered_bytes()
    );
    // THE no-double-pay assertion: total bytes fetched across BOTH sources is
    // within a small bounded slop of the blob size.
    let total_delivered = src_fast.delivered_bytes() + src_slow.delivered_bytes();
    assert!(
        total_delivered <= total + 8 * 1024 * 1024,
        "the stolen tail must NOT be fetched twice: delivered {total_delivered} \
         (fast={}, slow={}) for a {total}-byte blob",
        src_fast.delivered_bytes(),
        src_slow.delivered_bytes()
    );
    Ok(())
}

/// A fast source and a slow one, each with a steady rate, over a 128 MiB
/// blob. The fast source finishes its half first and steals from the slow
/// one by the two rates, so both finish together: the slow source is
/// stolen from once, keeps its one stream, and stops that stream at the
/// split. A midpoint split would leave the slow source enough for a second
/// steal, and a third. Each completed range logs, at info, the provider that
/// served it and the extent it completed (#2332): the victim's extent ends
/// where its stream stopped, so the logged extents tile the blob.
#[tokio::test(start_paused = true)]
async fn a_slow_victim_is_stolen_from_once() -> anyhow::Result<()> {
    let data = blob(128 * MIB as usize);
    let total = data.len() as u64;
    let ledger_fast = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_slow = Arc::new(PoolLedger::new(Cumulative::default()));
    let fast = ScriptedSource::new(data.clone())?
        .throttled(Duration::from_millis(1))
        .paying(Arc::clone(&ledger_fast));
    let slow = ScriptedSource::new(data.clone())?
        .throttled(Duration::from_millis(4))
        .paying(Arc::clone(&ledger_slow));
    let root = fast.root();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(fast.clone(), ledger_fast, 0xA1, None),
        candidate(slow.clone(), ledger_slow, 0xB2, None),
    ])?;
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    // `set_default` is per-thread: `acquire` polls every worker on this one.
    let guard = tracing::subscriber::set_default(subscriber);
    tokio::time::timeout(
        Duration::from_mins(5),
        run_acquire(&store, &provider, root, total, &pacer, &funder, 2, None),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch stalled"))??;
    drop(guard);
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let (fast_opens, slow_opens) = (fast.opened_ranges(), slow.opened_ranges());
    assert_eq!(
        fast_opens.len(),
        2,
        "the fast source opens its half and one steal: {fast_opens:?} / {slow_opens:?}"
    );
    assert_eq!(
        slow_opens.len(),
        1,
        "the slow source keeps its one stream: {fast_opens:?} / {slow_opens:?}"
    );
    assert_eq!(
        slow.stopped_pulls(),
        1,
        "the slow source stops at the split"
    );
    let delivered = fast.delivered_bytes() + slow.delivered_bytes();
    assert!(
        delivered <= total + 2 * MIB,
        "no byte is fetched twice: delivered {delivered} of {total}"
    );

    let text = log.text();
    let message = "a lane completed its range";
    // The event's own fields follow its message; a span's precede it.
    let field = |fields: &str, key: &str| -> Option<String> {
        fields
            .split_whitespace()
            .find_map(|kv| kv.strip_prefix(key)?.strip_prefix('='))
            .map(str::to_owned)
    };
    let num = |fields: &str, key: &str| -> anyhow::Result<u64> {
        field(fields, key)
            .ok_or_else(|| anyhow::anyhow!("no {key} in {fields}"))?
            .parse()
            .map_err(|e| anyhow::anyhow!("{key} in {fields}: {e}"))
    };
    let hash = blake3::Hash::from_bytes(root).to_hex().to_string();
    let mut completed = Vec::new();
    for (head, fields) in text.lines().filter_map(|l| l.split_once(message)) {
        assert!(head.contains(" INFO "), "{text}");
        assert_eq!(field(fields, "hash"), Some(hash.clone()), "{text}");
        assert!(num(fields, "landed")? > 0, "{text}");
        let from = field(fields, "provider").unwrap_or_default().to_lowercase();
        completed.push((from, num(fields, "offset")?, num(fields, "len")?));
    }
    let slow_addr = Address::repeat_byte(0xB2).to_string().to_lowercase();
    let fast_addr = Address::repeat_byte(0xA1).to_string().to_lowercase();
    let by = |addr: &str| completed.iter().filter(|(p, ..)| p == addr).count();
    assert_eq!(
        (by(&fast_addr), by(&slow_addr)),
        (2, 1),
        "the fast source completes its half and the steal, the slow one its trimmed range: {text}"
    );
    completed.sort_by_key(|&(_, offset, _)| offset);
    let mut at = 0;
    for (_, offset, len) in &completed {
        assert_eq!(*offset, at, "the completed extents tile the blob: {text}");
        at = offset.saturating_add(*len);
    }
    assert_eq!(at, total, "the completed extents tile the blob: {text}");
    Ok(())
}

/// #2376: the slow source of [`a_slow_victim_is_stolen_from_once`] faults
/// after the fast one stole its tail. The fault line names the range the
/// lane held after the trim, which ends at the steal's split, and the bytes
/// it re-queued: the missing bytes of that range, with the verified ones
/// `landed`. The range the lane picked runs past the split, so the stolen
/// tail never reads as re-queued. The steal line names the blob.
#[tokio::test(start_paused = true)]
async fn a_fault_after_a_steal_logs_the_range_the_lane_held() -> anyhow::Result<()> {
    let data = blob(128 * MIB as usize);
    let total = data.len() as u64;
    let ledger_fast = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_slow = Arc::new(PoolLedger::new(Cumulative::default()));
    let fast = ScriptedSource::new(data.clone())?
        .throttled(Duration::from_millis(1))
        .paying(Arc::clone(&ledger_fast));
    // The fast source finishes its 64 MiB half when the slow one has
    // delivered about 16 MiB, and the steal leaves the slow one about
    // 26 MiB. The fault lands between the two.
    let slow = ScriptedSource::new(data.clone())?
        .throttled(Duration::from_millis(4))
        .paying(Arc::clone(&ledger_slow))
        .with_fault_after(20 * MIB as usize, || anyhow::anyhow!("scripted fault"));
    let root = fast.root();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(fast.clone(), ledger_fast, 0xA1, None),
        candidate(slow.clone(), ledger_slow, 0xB2, None),
    ])?;
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    // `set_default` is per-thread: `acquire` polls every worker on this one.
    let guard = tracing::subscriber::set_default(subscriber);
    tokio::time::timeout(
        Duration::from_mins(5),
        run_acquire(&store, &provider, root, total, &pacer, &funder, 2, None),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch stalled"))??;
    drop(guard);
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let text = log.text();
    // The event's own fields follow its message; a span's precede it.
    let field = |fields: &str, key: &str| -> Option<String> {
        fields
            .split_whitespace()
            .find_map(|kv| kv.strip_prefix(key)?.strip_prefix('='))
            .map(str::to_owned)
    };
    let num = |fields: &str, key: &str| -> anyhow::Result<u64> {
        field(fields, key)
            .ok_or_else(|| anyhow::anyhow!("no {key} in {fields}"))?
            .parse()
            .map_err(|e| anyhow::anyhow!("{key} in {fields}: {e}"))
    };
    let hash = blake3::Hash::from_bytes(root).to_hex().to_string();
    let slow_addr = Address::repeat_byte(0xB2).to_string().to_lowercase();

    let steal_message = "stole the tail of a lane's missing remainder";
    let steals: Vec<&str> = text
        .lines()
        .filter_map(|l| Some(l.split_once(steal_message)?.1))
        .filter(|fields| {
            field(fields, "victim").is_some_and(|v| v.to_lowercase().contains(&slow_addr))
        })
        .collect();
    let [steal] = steals.as_slice() else {
        anyhow::bail!("one steal from the slow source: {text}");
    };
    assert_eq!(field(steal, "hash"), Some(hash.clone()), "{text}");
    let split = num(steal, "split")?;

    let faults: Vec<&str> = text
        .lines()
        .filter_map(|l| Some(l.split_once("a lane faulted; its remainder")?.1))
        .filter(|fields| fields.to_lowercase().contains(&slow_addr))
        .collect();
    let [fault] = faults.as_slice() else {
        anyhow::bail!("one fault of the slow source: {text}");
    };
    let (offset, len) = (num(fault, "offset")?, num(fault, "len")?);
    let (landed, requeued) = (num(fault, "landed")?, num(fault, "requeued")?);
    let (picked_offset, picked_len) = (num(fault, "picked_offset")?, num(fault, "picked_len")?);
    assert_eq!(
        offset.saturating_add(len),
        split,
        "the held range ends at the split: {text}"
    );
    assert!(landed > 0 && requeued > 0, "{text}");
    assert_eq!(
        landed.saturating_add(requeued),
        len,
        "what landed and what re-queued make up the held range: {text}"
    );
    assert_eq!(picked_offset, offset, "{text}");
    assert!(
        picked_len > len,
        "the pick runs past the split into the stolen tail: {text}"
    );
    Ok(())
}

/// #2348's shape over a three-block blob: a fast partial holder F covers
/// block 0 only; a slow partial holder S covers blocks 1 and 2 and runs
/// at a twentieth of F's rate, or at F's per-read delay times
/// `slow_per_read` ms when given. Each holder gets its own blocks; F
/// finishes block 0 in a few seconds and parks, since it does not cover
/// S's last block. `refuse` makes F refuse blocks 1 and 2 with that
/// fault; `widen` gives F's lane its stream hooks. Returns F, S, the
/// blob, the sources, and the store and its directory.
#[allow(clippy::type_complexity, reason = "a test fixture's one return tuple")]
fn slow_leg_fixture(
    refuse: Option<fn() -> anyhow::Error>,
    slow_per_read: Option<u64>,
    widen: Option<super::LaneWiden>,
) -> anyhow::Result<(
    ScriptedSource,
    ScriptedSource,
    Vec<u8>,
    StaticSources<ScriptedSource>,
    ClientRangedStore,
    tempfile::TempDir,
)> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let n = num_blocks(total);
    let ledger_fast = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_slow = Arc::new(PoolLedger::new(Cumulative::default()));
    let mut fast = ScriptedSource::new(data.clone())?
        .throttled(Duration::from_millis(1))
        .paying(Arc::clone(&ledger_fast));
    if let Some(make) = refuse {
        fast = fast.refusing_blocks(&[1, 2], make);
    }
    let slow = ScriptedSource::new(data.clone())?
        .throttled(Duration::from_millis(slow_per_read.unwrap_or(20)))
        .paying(Arc::clone(&ledger_slow));
    let root = fast.root();
    let (store, dir) = fresh_store(root, total);
    let mut fast_lane = candidate(fast.clone(), ledger_fast, 0xA1, Some(cov(n, &[0])));
    fast_lane.widen = widen;
    let provider = StaticSources::new(vec![
        fast_lane,
        candidate(slow.clone(), ledger_slow, 0xB2, Some(cov(n, &[1, 2]))),
    ])?;
    Ok((fast, slow, data, provider, store, dir))
}

/// #2348: a parked lane steals a slow leg's tail outside its own
/// coverage, by pull-through, once the slow leg's rate holds over
/// `PACE_WINDOW`. Its parked worker finds the steal on the
/// `STEAL_RECHECK` clock: no peer event wakes it. The slow lane keeps its
/// one stream and stops it at the split, and no byte is fetched twice.
#[tokio::test(start_paused = true)]
async fn a_parked_lane_steals_a_slow_legs_tail_after_the_recheck() -> anyhow::Result<()> {
    let (fast, slow, data, provider, store, dir) = slow_leg_fixture(None, None, None)?;
    let total = data.len() as u64;
    let root = fast.root();
    let started = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_mins(10),
        run_acquire(
            &store,
            &provider,
            root,
            total,
            &BudgetPacer::new(),
            &no_funding(),
            2,
            None,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch stalled"))??;
    let took = started.elapsed();
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let slow_first = slow
        .timeline()
        .first()
        .map(|&(_, opened, _)| opened)
        .ok_or_else(|| anyhow::anyhow!("the slow source opened no leg"))?;
    let stolen: Vec<_> = fast
        .timeline()
        .into_iter()
        .filter(|&(start, _, _)| start >= DISCOVERY_BLOCK_BYTES)
        .collect();
    assert_eq!(
        stolen.len(),
        1,
        "F steals S's tail once: {:?} / {:?}",
        fast.opened_ranges(),
        slow.opened_ranges()
    );
    let steal_at = stolen.first().map(|&(_, opened, _)| opened);
    assert!(
        steal_at.is_some_and(|at| at >= slow_first + crate::pace::PACE_WINDOW),
        "the steal waits for the slow leg's evidence"
    );
    assert_eq!(slow.opened_ranges().len(), 1, "S keeps its one stream");
    assert_eq!(slow.stopped_pulls(), 1, "S stops at the split");
    let delivered = fast.delivered_bytes() + slow.delivered_bytes();
    assert!(
        delivered <= total + decdn_bao_range::CHUNK_GROUP_BYTES,
        "no byte is fetched twice: delivered {delivered} of {total}"
    );
    // S alone would take 128 MiB at its rate: 160 s.
    assert!(took < Duration::from_secs(80), "the fetch took {took:?}");
    Ok(())
}

/// #2348: a slow-victim steal whose node refuses `Declined` puts the tail
/// back in the queue and bars the lane from pull-through, so it is asked
/// for that tail once. The slow lane, which covers it, finishes the fetch.
#[tokio::test(start_paused = true)]
async fn a_refused_slow_victim_steal_requeues_and_bars_the_lane() -> anyhow::Result<()> {
    fn too_large() -> anyhow::Error {
        anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Declined))
    }
    let (fast, slow, data, provider, store, dir) = slow_leg_fixture(Some(too_large), None, None)?;
    let total = data.len() as u64;
    let root = fast.root();
    tokio::time::timeout(
        Duration::from_mins(10),
        run_acquire(
            &store,
            &provider,
            root,
            total,
            &BudgetPacer::new(),
            &no_funding(),
            2,
            None,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch stalled"))??;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    let asked = fast
        .opened_ranges()
        .into_iter()
        .filter(|&(start, _)| start >= DISCOVERY_BLOCK_BYTES)
        .count();
    assert_eq!(
        asked,
        1,
        "F is asked for S's tail once: {:?}",
        fast.opened_ranges()
    );
    assert!(
        slow.opened_ranges().len() >= 2,
        "S takes the re-queued tail on a new leg: {:?}",
        slow.opened_ranges()
    );
    Ok(())
}

/// #2348: a slow-victim steal refused with `NotFound` puts the tail back
/// in the queue each time, and the lane is barred from pull-through after
/// `ABSENT_AFTER_NOT_FOUND` such answers. The lane keeps its own covered
/// block, the fetch completes, and no byte is fetched twice.
#[tokio::test(start_paused = true)]
async fn a_slow_victim_steal_refused_as_not_found_is_bounded() -> anyhow::Result<()> {
    fn not_found() -> anyhow::Error {
        anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
    }
    let (fast, slow, data, provider, store, dir) = slow_leg_fixture(Some(not_found), None, None)?;
    let total = data.len() as u64;
    let root = fast.root();
    tokio::time::timeout(
        Duration::from_mins(10),
        run_acquire(
            &store,
            &provider,
            root,
            total,
            &BudgetPacer::new(),
            &no_funding(),
            2,
            None,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch stalled"))??;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    let opened = fast.opened_ranges();
    let asked = opened
        .iter()
        .filter(|&&(start, _)| start >= DISCOVERY_BLOCK_BYTES)
        .count();
    assert!(
        (1..=crate::source_set::ABSENT_AFTER_NOT_FOUND as usize).contains(&asked),
        "F is asked for S's tail {asked} times: {opened:?}"
    );
    assert!(
        opened
            .iter()
            .any(|&(start, _)| start < DISCOVERY_BLOCK_BYTES),
        "F serves its own block: {opened:?}"
    );
    let delivered = fast.delivered_bytes() + slow.delivered_bytes();
    assert!(
        delivered <= total + 2 * MIB,
        "no byte is fetched twice: delivered {delivered} of {total}"
    );
    Ok(())
}

/// #2348: while no slow-victim steal is due, a parked lane's steal
/// re-check takes no stream. S runs at a third of F's rate, under the
/// slow-victim gap, so F parks through several re-checks; its lane asks
/// for a stream to start again only on a peer's wake, and gives back
/// every stream it takes.
#[tokio::test(start_paused = true)]
async fn a_steal_recheck_takes_no_stream_while_no_steal_is_due() -> anyhow::Result<()> {
    let (widen, count) = counting_widen(1);
    let (fast, slow, data, provider, store, dir) = slow_leg_fixture(None, Some(3), Some(widen))?;
    let total = data.len() as u64;
    let root = fast.root();
    let started = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_mins(10),
        run_acquire(
            &store,
            &provider,
            root,
            total,
            &BudgetPacer::new(),
            &no_funding(),
            2,
            None,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch stalled"))??;
    let took = started.elapsed();
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        fast.opened_ranges()
            .iter()
            .all(|&(start, _)| start < DISCOVERY_BLOCK_BYTES),
        "no steal is due at a 3x gap: {:?}",
        fast.opened_ranges()
    );
    assert!(
        took >= 3 * super::STEAL_RECHECK,
        "F parks through several re-checks: {took:?}"
    );
    let restarts = count
        .calls()
        .iter()
        .filter(|(kind, _)| *kind == super::GrowFor::Restart)
        .count();
    assert!(
        restarts <= 2,
        "a re-check with no steal due asks for no stream: {restarts} asks, {:?}",
        count.calls()
    );
    assert_eq!(count.released(), count.granted());
    drop(slow);
    Ok(())
}

/// Admit `[start, start + len)` of `data` into `store`, as a leg that
/// delivered it would: the frontier a steal reads.
async fn admit_prefix(
    store: &ClientRangedStore,
    data: &[u8],
    start: u64,
    len: u64,
) -> anyhow::Result<()> {
    let range = decdn_bao_range::align_range(start, len, data.len() as u64)?;
    let outboard =
        bao_tree::io::outboard::PreOrderMemOutboard::create(data, decdn_bao_range::IROH_BLOCK_SIZE);
    let slice = data
        .get(usize::try_from(range.fetch_start())?..usize::try_from(range.fetch_end())?)
        .ok_or_else(|| anyhow::anyhow!("admit range out of bounds"))?;
    let bao =
        decdn_bao_range::encode_verified_range(store.root(), &range, slice, outboard.data.into())?;
    store.admit(range, bao).await?;
    Ok(())
}

/// A steal after the victim delivered part of its range: two gated full
/// holders of a 128 MiB blob each open one half. Once both have opened,
/// the victim's range is made present up to `frontier_of(start, len)`,
/// then the thief is released: it finishes its own half and may steal.
/// The thief's legs stall 1 s before their first byte, so a victim that
/// steals back does so before the thief's steal leg delivers.
/// `victim_release` opens the victim's gate. Returns the thief's and the
/// victim's opens and the victim's first range and frontier.
async fn steal_after_victim_frontier(
    frontier_of: impl Fn(u64, u64) -> u64,
    victim_release: impl AsyncFn(&ScriptedSource, &ScriptedSource, &tokio::sync::watch::Sender<bool>),
) -> anyhow::Result<StealRun> {
    let data = blob(128 * MIB as usize);
    let lt = Arc::new(PoolLedger::new(Cumulative::default()));
    let lv = Arc::new(PoolLedger::new(Cumulative::default()));
    let (thief_gate, thief_held) = tokio::sync::watch::channel(false);
    let (victim_gate, victim_held) = tokio::sync::watch::channel(false);
    let thief = ScriptedSource::new(data.clone())?
        .gated_on(thief_held)
        .slow_to_start(Duration::from_secs(1))
        .paying(Arc::clone(&lt));
    let victim = ScriptedSource::new(data.clone())?
        .gated_on(victim_held)
        .paying(Arc::clone(&lv));
    let (root, total) = (thief.root(), thief.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(thief.clone(), lt, 0xA1, None),
        candidate(victim.clone(), lv, 0xB2, None),
    ])?;
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let fetch = run_acquire(&store, &provider, root, total, &pacer, &funder, 2, None);
    let script = async {
        while thief.opened_ranges().is_empty() || victim.opened_ranges().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let (start, len) = victim
            .opened_ranges()
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("the victim opened a range"))?;
        let frontier = frontier_of(start, len);
        admit_prefix(&store, &data, start, frontier - start).await?;
        thief_gate.send_replace(true);
        victim_release(&thief, &victim, &victim_gate).await;
        anyhow::Ok((start, len, frontier))
    };
    let (fetched, scripted) = tokio::time::timeout(
        Duration::from_mins(5),
        futures_util::future::join(fetch, script),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch or the script stalled"))?;
    fetched?;
    let (start, len, frontier) = scripted?;
    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical after the steal"
    );
    Ok(StealRun {
        thief: thief.opened_ranges(),
        victim: victim.opened_ranges(),
        victim_stops: victim.stopped_pulls(),
        delivered: thief.delivered_bytes() + victim.delivered_bytes(),
        victim_range: (start, len),
        frontier,
    })
}

/// What [`steal_after_victim_frontier`] observed.
struct StealRun {
    thief: Vec<(u64, u64)>,
    victim: Vec<(u64, u64)>,
    /// The victim's pulls stopped before the end of their range.
    victim_stops: u32,
    /// Wire bytes both sources delivered.
    delivered: u64,
    victim_range: (u64, u64),
    frontier: u64,
}

/// A steal from a victim that delivered past its picked midpoint splits
/// the victim's MISSING remainder: the thief takes its second half (the
/// victim has no rate yet), and the victim keeps the first half on its
/// open stream. The victim opens no new stream, stops its one pull at the
/// split, and no byte past the split is fetched by both lanes.
#[tokio::test(start_paused = true)]
async fn a_steal_splits_the_victims_missing_remainder() -> anyhow::Result<()> {
    let run = steal_after_victim_frontier(
        |start, len| start + len / 8 * 5,
        async |thief, _, gate| open_when(|| thief.opened_ranges().len() >= 2, gate).await,
    )
    .await?;
    let (start, len) = run.victim_range;
    let end = start + len;
    let split = run.frontier + (end - run.frontier) / 2;
    let seen = (&run.thief, &run.victim, run.frontier);
    assert_eq!(
        run.thief.get(1).copied(),
        Some((split, end - split)),
        "the thief steals the second half of the victim's missing remainder: {seen:?}",
    );
    assert_eq!(
        run.victim,
        vec![(start, len)],
        "the victim keeps its one stream and opens no new one: {seen:?}",
    );
    assert_eq!(
        run.victim_stops, 1,
        "the victim stops its pull at the split"
    );
    // The victim streams its range from its start, the bytes the test
    // admitted included, so it re-delivers `[start, frontier)` once. Past
    // the split only the thief delivers.
    let wire = |bytes: u64| bytes + bytes / 1024 * 64 / 16;
    assert!(
        run.delivered <= wire(128 * MIB + (run.frontier - start)) + 2 * MIB,
        "a byte past the split was fetched twice: delivered {} of {}",
        run.delivered,
        128 * MIB,
    );
    Ok(())
}

/// A victim whose missing remainder is below the split floor is not
/// stolen from, however long its picked range: the thief parks and the
/// victim finishes its own range.
#[tokio::test(start_paused = true)]
async fn a_victim_with_a_small_missing_remainder_is_not_stolen_from() -> anyhow::Result<()> {
    let run = steal_after_victim_frontier(
        |start, len| start + len / 16 * 15,
        async |thief, _, gate| {
            while thief.delivered_bytes() < 64 * MIB {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // Every task idles before virtual time moves on, so the thief
            // has picked by the time this sleep ends.
            tokio::time::sleep(Duration::from_millis(100)).await;
            gate.send_replace(true);
        },
    )
    .await?;
    assert_eq!(
        run.thief.len(),
        1,
        "the thief must not steal a 4 MiB remainder: {:?}",
        run.thief
    );
    assert_eq!(
        run.victim.len(),
        1,
        "the victim keeps its range: {:?}",
        run.victim
    );
    Ok(())
}

/// The multi-thread variant of the no-double-pay guard, deterministically
/// hitting the completed-but-uncleared window on a real 2-thread runtime.
/// `src_slow_finish` delivers its whole segment then stalls INSIDE `finish`,
/// so its completed range stays in `in_flight` for the whole stall.
/// `src_stealer` starts late, finishes its own segment, and (with `pending`
/// empty) steals that completed, fully-present range. The present-bytes
/// backstop skips it, so total fetched stays near the blob size.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forced_steal_no_double_pay_on_multi_thread_runtime() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    let total = data.len() as u64;
    let ledger_finish = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_stealer = Arc::new(PoolLedger::new(Cumulative::default()));
    // Delivers its segment fast, then holds it completed-but-uncleared for
    // 500 ms inside `finish`: the window a peer steals into.
    let src_slow_finish = ScriptedSource::new(data.clone())?
        .slow_finish(Duration::from_millis(500))
        .paying(Arc::clone(&ledger_finish));
    // Starts 100 ms late so the other source is already parked in `finish`
    // by the time this one frees up and steals it.
    let src_stealer = ScriptedSource::new(data.clone())?
        .slow_to_start(Duration::from_millis(100))
        .paying(Arc::clone(&ledger_stealer));
    let root = src_slow_finish.root();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(
            src_slow_finish.clone(),
            Arc::clone(&ledger_finish),
            0xA1,
            None,
        ),
        candidate(src_stealer.clone(), ledger_stealer, 0xB2, None),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical on the multi-thread runtime"
    );

    let total_delivered = src_slow_finish.delivered_bytes() + src_stealer.delivered_bytes();
    // The backstop makes this exactly the blob size (every present-range steal
    // is skipped); without it the stolen tail is re-fetched, +8 MiB here.
    assert!(
        total_delivered <= total + 4 * 1024 * 1024,
        "a completed-but-uncleared range must not be re-fetched: delivered \
         {total_delivered} (slow_finish={}, stealer={}) for a {total}-byte blob",
        src_slow_finish.delivered_bytes(),
        src_stealer.delivered_bytes(),
    );
    // The stolen range was already present, so the steal must not cancel the
    // victim: its leg reaches `finish` and bills its own lane.
    let finish_committed = ledger_finish.committed();
    assert!(
        finish_committed.bytes > U256::ZERO,
        "a victim whose tail is already present must finish and bill its leg: \
         {finish_committed:?}"
    );
    Ok(())
}

/// A node that signs a size of zero for a bounded open fails the wire
/// bound's alignment. The error is the node's, not ours: the node cools,
/// and the other source finishes the blob.
#[tokio::test(start_paused = true)]
async fn a_zero_size_signed_for_a_bounded_open_cools_only_that_node() -> anyhow::Result<()> {
    let data = blob(8 * 1024 * 1024);
    let total = data.len() as u64;
    let ledger_liar = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_honest = Arc::new(PoolLedger::new(Cumulative::default()));
    let liar = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, || {
            crate::aligned_wire_len(0, 16_384, 0)
                .err()
                .unwrap_or_else(|| anyhow::anyhow!("a zero size must not align"))
        })
        .paying(Arc::clone(&ledger_liar));
    let honest = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_honest));
    let root = honest.root();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(liar, ledger_liar, 0xA1, None),
        candidate(honest, ledger_honest, 0xB2, None),
    ])?;
    let health: Arc<PeerHealth> = Arc::default();
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            health: Arc::clone(&health),
            ..Knobs::lanes(2)
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        !matches!(
            health.health(Address::repeat_byte(0xA1)),
            Health::Healthy { streak: 0 }
        ),
        "the node that signed zero cooled: {:?}",
        health.health(Address::repeat_byte(0xA1))
    );
    Ok(())
}

/// A fatal fault ends the whole acquire with THAT typed error and does NOT
/// reassign the failed source's range to a peer. `src_terminal` (lane 0)
/// owns the first segment and faults at byte 0 with a local fault
/// ([`crate::LocalPullFault`]): only the user can fix it, so no other lane
/// can. `src_peer` (lane 1) is slow to start, so it is still on its OWN
/// second segment when the fatal fault ends the acquire.
#[tokio::test]
async fn terminal_fault_propagates_and_is_not_reassigned() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    let total = data.len() as u64;
    let ledger_terminal = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_peer = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_terminal = ScriptedSource::new(data.clone())?
        .with_fault_after(0, || {
            anyhow::anyhow!("keystore unreadable").context(crate::LocalPullFault)
        })
        .paying(Arc::clone(&ledger_terminal));
    let src_peer = ScriptedSource::new(data.clone())?
        .slow_to_start(Duration::from_secs(10))
        .paying(Arc::clone(&ledger_peer));
    let root = src_terminal.root();
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_terminal.clone(), ledger_terminal, 0xA1, None),
        candidate(src_peer, ledger_peer, 0xB2, None),
    ])?;
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        run_acquire(
            &store,
            &provider,
            root,
            total,
            &BudgetPacer::new(),
            &no_funding(),
            2,
            None,
        ),
    )
    .await
    .expect("a fatal fault must end the acquire promptly, not hang");

    let err = result.expect_err("a fatal fault must fail the acquire");
    assert!(
        err.downcast_ref::<crate::LocalPullFault>().is_some(),
        "the fatal error must propagate verbatim, not be masked: {err:#}"
    );

    // Lane 0 delivered nothing (it faulted at byte 0) and its range was NOT
    // reassigned: a region well inside lane 0's first segment is still entirely
    // missing.
    assert_eq!(
        src_terminal.delivered_bytes(),
        0,
        "the terminal source faulted before delivering a byte"
    );
    let probe = 16 * 1024 * 1024;
    let missing =
        crate::driver::contiguous_byte_ranges(&store.missing_ranges(0, probe).await?, total);
    let missing_bytes: u64 = missing.iter().map(|(_, l)| *l).fold(0, u64::saturating_add);
    assert_eq!(
        missing_bytes, probe,
        "the failed source's range must not be reassigned to a peer"
    );
    Ok(())
}

/// The pool-wide gate: a run registry's `total_committed()` sums EVERY
/// registered lane, including one this acquire never starts: a concurrent
/// fetch's lane sharing the same deposit. Lane C is registered but is not a
/// source here; it carries a prior spend of 68 of the 100-unit deposit.
/// Summed over just this acquire's own lanes the pool looks fully solvent;
/// summed the pool-wide way (`Some(&reg)`), C's spend already claims most
/// of the deposit, so A's second leg is refused and A is priced out.
#[tokio::test(start_paused = true)]
#[allow(clippy::too_many_lines)] // three registered lanes, then one acquire
async fn pool_wide_spent_gates_on_other_run_lanes() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    let total = data.len() as u64;
    let deposit = U256::from(100u64);
    let other_lane_spend = U256::from(68u64);

    let reg = LaneLedgers::new();
    let handle_a = reg.get_or_insert(
        LaneKey {
            pool_id: B256::ZERO,
            signer: Address::ZERO,
            provider: Address::repeat_byte(0xA1),
        },
        || LaneHandle {
            ledger: Arc::new(PoolLedger::new(Cumulative::default())),
            ctx: Arc::new(Mutex::new(ctx_with(0xA1, deposit))),
        },
    );
    let handle_b = reg.get_or_insert(
        LaneKey {
            pool_id: B256::ZERO,
            signer: Address::ZERO,
            provider: Address::repeat_byte(0xB2),
        },
        || LaneHandle {
            ledger: Arc::new(PoolLedger::new(Cumulative::default())),
            ctx: Arc::new(Mutex::new(ctx_with(0xB2, deposit))),
        },
    );
    // Lane C belongs to a DIFFERENT concurrent fetch on the same run.
    reg.get_or_insert(
        LaneKey {
            pool_id: B256::ZERO,
            signer: Address::ZERO,
            provider: Address::repeat_byte(0xC3),
        },
        || LaneHandle {
            ledger: Arc::new(PoolLedger::new(Cumulative {
                bytes: U256::from(68u64 * 1024 * 1024),
                amount: other_lane_spend,
            })),
            ctx: Arc::new(Mutex::new(ctx_with(0xC3, deposit))),
        },
    );

    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&handle_a.ledger));
    // Lane B faults at its first byte on every open: it contributes
    // nothing, so its 32 MiB segment goes to lane A as a second leg.
    let src_b = ScriptedSource::new(data.clone())?
        .with_fault_after(0, || anyhow::anyhow!("scripted immediate fault"))
        .paying(Arc::clone(&handle_b.ledger));
    let root = src_a.root();
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate_ctx(
            src_a,
            Arc::clone(&handle_a.ledger),
            Arc::clone(&handle_a.ctx),
            None,
        ),
        candidate_ctx(
            src_b,
            Arc::clone(&handle_b.ledger),
            Arc::clone(&handle_b.ctx),
            None,
        ),
    ])?;
    let health: Arc<PeerHealth> = Arc::default();
    let err = run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            give_up_after: Some(Duration::from_mins(1)),
            ledgers: Some(&reg),
            health: Arc::clone(&health),
            ..Knobs::lanes(2)
        },
    )
    .await
    .expect_err("the pool-wide spend must refuse the second leg");
    assert!(err.downcast_ref::<GaveUp>().is_some(), "{err:#}");
    assert_matches!(
        health.health(Address::repeat_byte(0xA1)),
        Health::Unaffordable { .. },
        "the pool-wide view priced A out: {:?}",
        health.health(Address::repeat_byte(0xA1))
    );

    let missing =
        crate::driver::contiguous_byte_ranges(&store.missing_ranges(0, total).await?, total);
    let missing_bytes: u64 = missing.iter().map(|(_, l)| *l).fold(0, u64::saturating_add);
    assert!(
        missing_bytes >= 30 * 1024 * 1024,
        "the refused segment must stay unfetched (a whole ~32 MiB): only \
         {missing_bytes} bytes missing"
    );
    Ok(())
}

/// Per-provider payment lanes. Two sources with DISTINCT providers each pay
/// their OWN ledger: the fetch assembles byte-identical, and each lane's
/// cumulative advances INDEPENDENTLY, tracking exactly the wire that source
/// delivered (never the peer's).
///
/// Each lane covers one discovery block of a two-block blob, so neither can
/// steal the other's range. The scripted double bills a leg only in
/// `finish` or `stop`, so a leg dropped mid-stream would read as unpaid
/// here and hide which ledger the lane uses.
#[tokio::test]
async fn distinct_providers_each_pay_their_own_lane() -> anyhow::Result<()> {
    let data = blob(usize::try_from(2 * DISCOVERY_BLOCK_BYTES)?);
    let total = data.len() as u64;
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);

    let lane_a = candidate(src_a, Arc::clone(&ledger_a), 0xA1, Some(cov(2, &[0])));
    let lane_b = candidate(src_b, Arc::clone(&ledger_b), 0xB2, Some(cov(2, &[1])));
    let provider_a = lane_a.ctx.lock().expect("ctx").provider;
    let provider_b = lane_b.ctx.lock().expect("ctx").provider;
    assert_ne!(
        provider_a, provider_b,
        "the two lanes must pay two DIFFERENT providers"
    );
    let provider = StaticSources::new(vec![lane_a, lane_b])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;
    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical across two distinct-provider lanes"
    );

    let committed_a = ledger_a.committed();
    let committed_b = ledger_b.committed();
    assert!(
        committed_a.amount > U256::ZERO && committed_b.amount > U256::ZERO,
        "both lanes must have advanced their own cumulative: a={committed_a:?} b={committed_b:?}"
    );
    assert!(
        committed_a.bytes < U256::from(total) && committed_b.bytes < U256::from(total),
        "neither lane alone may bill the whole blob; a shared ledger would: \
         a={committed_a:?} b={committed_b:?} total={total}"
    );
    assert!(
        committed_a.bytes.saturating_add(committed_b.bytes) >= U256::from(total),
        "the two independent lanes must together cover the whole blob: a={committed_a:?} \
         b={committed_b:?} total={total}"
    );
    Ok(())
}

/// A [`Pacer`] that records the minimum `remaining_deposit` any `decide` saw,
/// then defers to [`BudgetPacer`]. Proves what balance the workers actually
/// gated on.
struct MinRemainingPacer {
    inner: BudgetPacer,
    min_remaining: Mutex<Option<U256>>,
}

impl Pacer for MinRemainingPacer {
    fn decide(&self, s: &PaceState) -> PaceDecision {
        if let Ok(mut g) = self.min_remaining.lock() {
            *g = Some(g.map_or(s.remaining_deposit, |m| m.min(s.remaining_deposit)));
        }
        self.inner.decide(s)
    }
}

/// Shared-pool aggregate solvency. Two lanes draw on ONE pool deposit `D`.
/// Each worker's `remaining_deposit` is `D - Σ committed across EVERY lane`,
/// so the smallest balance any pacing decision saw drops below
/// `D - max(single-lane committed)`: the floor a per-lane gate could never
/// go under.
#[tokio::test]
async fn concurrent_lanes_gate_on_the_shared_pool_balance() -> anyhow::Result<()> {
    let data = blob(8 * 1024 * 1024);
    let total = data.len() as u64;
    // A pool deposit far above the ~8-unit blob cost, so the fetch always
    // completes; the test reads the observed balances, not a refusal.
    let deposit = U256::from(1_000u64);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);
    let pacer = MinRemainingPacer {
        inner: BudgetPacer::new(),
        min_remaining: Mutex::new(None),
    };

    // Both lanes' ctxs carry the SAME shared pool deposit `D`.
    let provider = StaticSources::new(vec![
        candidate_ctx(
            src_a,
            Arc::clone(&ledger_a),
            Arc::new(Mutex::new(ctx_with(0xA1, deposit))),
            None,
        ),
        candidate_ctx(
            src_b,
            Arc::clone(&ledger_b),
            Arc::new(Mutex::new(ctx_with(0xB2, deposit))),
            None,
        ),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &pacer,
        &no_funding(),
        4,
        None,
    )
    .await?;
    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "the fetch still assembles byte-identical under the shared-solvency gate"
    );

    let committed_a = ledger_a.committed().amount;
    let committed_b = ledger_b.committed().amount;
    assert!(
        committed_a > U256::ZERO && committed_b > U256::ZERO,
        "both lanes must have paid, so the aggregate exceeds either lane alone"
    );
    let max_lane = committed_a.max(committed_b);
    let aggregate = committed_a.saturating_add(committed_b);
    let min_remaining = pacer
        .min_remaining
        .lock()
        .expect("min lock")
        .expect("at least one decide ran");

    // The aggregate gate: the lowest balance a worker saw is `D - Σ committed`.
    assert_eq!(
        min_remaining,
        deposit.saturating_sub(aggregate),
        "a worker must have gated on the SHARED remaining (deposit minus every lane's spend)"
    );
    // And that is strictly below the per-lane floor `D - max_lane`.
    assert!(
        min_remaining < deposit.saturating_sub(max_lane),
        "the shared gate must see less than a single lane's own remaining: \
         min={min_remaining:?} per_lane_floor={:?}",
        deposit.saturating_sub(max_lane)
    );
    Ok(())
}

/// The shared gate actually BLOCKS a lane (no collective overspend).
///
/// A 64 MiB blob splits into two 32 MiB segments. Lane B's source faults at
/// once on every open (delivers nothing), but its ledger is PRE-SEEDED with
/// a committed amount `prior_spend`: a peer lane that has already drawn
/// most of the pool on earlier streams. Lane A fetches its OWN 32 MiB
/// segment (a first leg always draws: voucher cost is unpriced until the
/// first open), then takes B's re-queued segment as a SECOND leg. By then
/// the aggregate reader reports `A_committed + prior_spend`, which is at or
/// over the deposit, so the second leg is REFUSED and A is priced out. The
/// acquire makes no further progress and gives up, and A never bills a
/// second segment.
#[tokio::test(start_paused = true)]
async fn shared_gate_refuses_a_second_leg_into_a_drained_pool() -> anyhow::Result<()> {
    let data = blob(64 * 1024 * 1024);
    let total = data.len() as u64;
    let deposit = U256::from(100u64);
    let prior_spend = U256::from(68u64);

    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative {
        bytes: U256::from(68u64 * 1024 * 1024),
        amount: prior_spend,
    }));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?
        .with_fault_after(0, || anyhow::anyhow!("scripted immediate fault"))
        .paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate_ctx(
            src_a.clone(),
            Arc::clone(&ledger_a),
            Arc::new(Mutex::new(ctx_with(0xA1, deposit))),
            None,
        ),
        candidate_ctx(
            src_b,
            Arc::clone(&ledger_b),
            Arc::new(Mutex::new(ctx_with(0xB2, deposit))),
            None,
        ),
    ])?;
    let result = run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        2,
        Some(Duration::from_mins(1)),
    )
    .await;

    // The gate blocked A's second leg, so the blob never completed.
    let err = result.expect_err("the shared gate must refuse A's second leg");
    assert!(err.downcast_ref::<GaveUp>().is_some(), "{err:#}");

    let committed_a = ledger_a.committed().amount;
    let committed_b = ledger_b.committed().amount;
    assert_eq!(
        committed_b, prior_spend,
        "the faulted peer lane billed nothing new"
    );
    // A billed its OWN one segment (~33 units of wire) and NOTHING for the
    // refused second.
    assert!(
        committed_a > U256::ZERO && committed_a < U256::from(50u64),
        "A must bill exactly ONE segment, never the refused second: committed_a={committed_a:?}"
    );
    assert!(
        src_a.delivered_bytes() < total,
        "A must not have delivered the whole blob: its second leg was refused: delivered={}",
        src_a.delivered_bytes()
    );
    // No-collective-overspend bound: combined committed stays within the
    // deposit plus at most one in-flight leg's overshoot.
    let combined = committed_a.saturating_add(committed_b);
    let one_leg_ceiling = deposit.saturating_add(U256::from(40u64));
    assert!(
        combined <= one_leg_ceiling,
        "combined committed must stay within deposit + one in-flight leg: \
         combined={combined:?} ceiling={one_leg_ceiling:?}"
    );
    Ok(())
}

// ---- stall watchdog (`watchdog`, selected at the worker's `tokio::select!`) ----

/// A store double whose `missing_ranges` replays a scripted sequence of
/// still-missing byte counts, so every branch of [`watchdog`] runs against an
/// exact progress history under a paused clock.
///
/// Only `total_bytes`/`missing_ranges` are reachable from `watchdog`; the rest
/// of the [`IngestStore`] surface returns an error rather than panicking, so a
/// future caller that starts using one gets a failure it can see.
struct ScriptedMissing {
    total: u64,
    /// Still-missing byte counts, one consumed per call. The LAST entry
    /// repeats forever, which is what lets a "never trips" assertion run to a
    /// timeout instead of running out of script.
    script: Mutex<std::collections::VecDeque<u64>>,
}

impl ScriptedMissing {
    fn new(total: u64, script: &[u64]) -> Self {
        Self {
            total,
            script: Mutex::new(script.iter().copied().collect()),
        }
    }

    fn next_missing(&self) -> u64 {
        let mut q = self.script.lock().expect("script lock");
        if q.len() > 1 {
            q.pop_front().unwrap_or(0)
        } else {
            q.front().copied().unwrap_or(0)
        }
    }
}

fn unsupported<T>() -> decdn_bao_range::RangedStoreError {
    let _ = std::marker::PhantomData::<T>;
    decdn_bao_range::RangedStoreError::Backend(Box::from("unsupported on ScriptedMissing"))
}

impl decdn_bao_range::RangedStore for ScriptedMissing {
    fn total_bytes(&self) -> u64 {
        self.total
    }

    fn present_ranges(&self) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        Box::pin(async { Err(unsupported::<()>()) })
    }

    fn missing_ranges(
        &self,
        byte_offset: u64,
        _byte_len: u64,
    ) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        let missing = self.next_missing();
        Box::pin(async move {
            if missing == 0 {
                return Ok(bao_tree::ChunkRanges::empty());
            }
            // 1 KiB per bao chunk; the byte counts the script names are
            // multiples of that.
            let start = bao_tree::ChunkNum(byte_offset / 1024);
            let end = bao_tree::ChunkNum((byte_offset + missing) / 1024);
            Ok(bao_tree::ChunkRanges::from(start..end))
        })
    }

    fn admit(
        &self,
        _range: decdn_bao_range::AlignedRange,
        _bao_bytes: bytes::Bytes,
    ) -> decdn_bao_range::RangedFuture<'_, ()> {
        Box::pin(async { Err(unsupported::<()>()) })
    }

    fn read(
        &self,
        _byte_offset: u64,
        _byte_len: u64,
    ) -> decdn_bao_range::RangedFuture<'_, bytes::Bytes> {
        Box::pin(async { Err(unsupported::<()>()) })
    }

    fn is_complete(&self) -> decdn_bao_range::RangedFuture<'_, bool> {
        Box::pin(async { Err(unsupported::<()>()) })
    }

    fn finalize(&self) -> decdn_bao_range::RangedFuture<'_, ()> {
        Box::pin(async { Err(unsupported::<()>()) })
    }
}

impl crate::source::IngestStore for ScriptedMissing {
    fn ingest_stream<'a, R>(
        &'a self,
        _range: &'a decdn_bao_range::AlignedRange,
        _reader: R,
        _on_progress: Option<&'a (dyn Fn(u64) + Send + Sync)>,
        _claimed_total: u64,
        _stop_at: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> crate::source::IngestFuture<'a, R>
    where
        R: crate::BaoRangeReader + 'a,
    {
        Box::pin(async { Err(anyhow::anyhow!("unsupported on ScriptedMissing")) })
    }
}

/// Whether `watchdog` trips within an hour of virtual time. `missing` scripts
/// the store's still-missing counts; `verified(k)` is the unit's verified-byte
/// counter during window `k`, set halfway into that window.
async fn watchdog_trips(
    missing: &[u64],
    verified: impl Fn(u64) -> u64,
    deadline: Duration,
) -> bool {
    let store = ScriptedMissing::new(64 * 1024 * 1024, missing);
    let counter = std::sync::atomic::AtomicU64::new(0);
    let feed = async {
        if deadline.is_zero() {
            return std::future::pending().await;
        }
        tokio::time::sleep(deadline / 2).await;
        for k in 0u64..=u64::MAX {
            counter.store(verified(k), std::sync::atomic::Ordering::Relaxed);
            tokio::time::sleep(deadline).await;
        }
    };
    let raced = async {
        tokio::select! {
            err = super::watchdog(&store, 0, 64 * 1024 * 1024, deadline, &counter) => {
                err.is_none()
            }
            () = feed => false,
        }
    };
    tokio::time::timeout(Duration::from_hours(1), raced)
        .await
        .unwrap_or(false)
}

/// A full window with bytes still missing and no verified byte is the
/// definition of a stall: the watchdog trips and the worker's range is
/// reassigned.
#[tokio::test(start_paused = true)]
async fn watchdog_trips_when_no_verified_byte_lands() {
    assert!(
        watchdog_trips(&[8192], |_| 0, LANE_WATCHDOG).await,
        "no verified byte across a full window must trip the watchdog"
    );
}

/// A source that verified bytes and then stops is a stall from the first
/// window without a verified byte.
#[tokio::test(start_paused = true)]
async fn watchdog_trips_when_verified_bytes_stop() {
    assert!(
        watchdog_trips(&[8192], |k| k.min(3) * 1024, LANE_WATCHDOG).await,
        "a source that stops verifying bytes must trip the watchdog"
    );
}

/// A fully delivered range (`missing == 0`) is left to `fill_gap`'s own
/// completion, NEVER tripped: the source is inside `finish`, draining the
/// vouchers for bytes it already delivered. Tripping here would reassign an
/// ALREADY-PAID range: a direct double-pay.
#[tokio::test(start_paused = true)]
async fn watchdog_never_trips_a_fully_delivered_range() {
    assert!(
        !watchdog_trips(&[0], |_| 0, LANE_WATCHDOG).await,
        "a delivered range must never be tripped while it finishes paying"
    );
}

/// A source that keeps verifying bytes resets the window at each sample, even
/// when it lands less than one 4 MiB ingest checkpoint per window, so the
/// store's missing count never moves (#2209).
#[tokio::test(start_paused = true)]
async fn watchdog_window_resets_on_verified_bytes_below_a_checkpoint() {
    assert!(
        !watchdog_trips(&[8192], |k| (k + 1) * 1024 * 1024, LANE_WATCHDOG).await,
        "verified bytes must reset the window before any checkpoint lands"
    );
}

/// A leg's first byte gets the first-byte grace, not the lane watchdog: a
/// cold miss whose first byte takes 20 s is not a stall.
#[tokio::test(start_paused = true)]
async fn watchdog_gives_the_first_byte_its_grace() {
    let store = ScriptedMissing::new(64 * 1024 * 1024, &[8192]);
    let counter = std::sync::atomic::AtomicU64::new(0);
    let start = tokio::time::Instant::now();
    let feed = async {
        tokio::time::sleep(Duration::from_secs(20)).await;
        for k in 1u64..=u64::MAX {
            counter.store(k * 1024, std::sync::atomic::Ordering::Relaxed);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    let tripped = tokio::time::timeout(Duration::from_mins(2), async {
        tokio::select! {
            err = super::watchdog(&store, 0, 64 * 1024 * 1024, LANE_WATCHDOG, &counter) => {
                err.is_none()
            }
            () = feed => false,
        }
    })
    .await
    .unwrap_or(false);
    assert!(!tripped, "tripped after {:?}", start.elapsed());

    // With no first byte at all, it trips once the grace ends.
    let silent = std::sync::atomic::AtomicU64::new(0);
    let start = tokio::time::Instant::now();
    let err = super::watchdog(&store, 0, 64 * 1024 * 1024, LANE_WATCHDOG, &silent).await;
    assert!(err.is_none(), "a trip, not a store error");
    assert_eq!(start.elapsed(), super::FIRST_BYTE_GRACE);
}

/// End-to-end: a source whose first byte takes 20 s serves the whole
/// blob on its first open; the lane watchdog never reassigns it.
#[tokio::test(start_paused = true)]
async fn a_slow_first_byte_is_not_a_stall() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .slow_to_start(Duration::from_secs(20));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None)])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        1,
        Some(Duration::from_mins(5)),
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(a.opened_ranges().len(), 1, "{:?}", a.opened_ranges());
    Ok(())
}

/// A zero window turns the watchdog off, as consumption pacing does.
#[tokio::test(start_paused = true)]
async fn watchdog_zero_deadline_never_trips() {
    assert!(
        !watchdog_trips(&[8192], |_| 0, Duration::ZERO).await,
        "a zero window must disable the watchdog"
    );
}

/// End-to-end: a source that opens, delivers a prefix, then WEDGES without
/// erroring is ended by the lane watchdog ALONE, and its unfetched remainder
/// is picked up by a healthy peer.
///
/// The segments are deliberately below `MIN_SPLIT_SIZE` (a 16 MiB blob over
/// two lanes) so the healthy peer CANNOT steal the wedged lane's tail: with
/// stealing unavailable, the watchdog is the only thing that can end the
/// wedge.
#[tokio::test(start_paused = true)]
async fn wedged_source_is_ended_by_the_watchdog_and_its_tail_reassigned() -> anyhow::Result<()> {
    let data = blob(16 * 1024 * 1024);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    // A delivers ~4 MiB (one INGEST_CHECKPOINT_BYTES) and then sleeps far
    // past the lane watchdog.
    let src_a = ScriptedSource::new(data.clone())?
        .stall_after(4 * 1024 * 1024, Duration::from_hours(1))
        .paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let total = src_a.total_bytes();
    let (store, dir) = fresh_store(root, total);
    let health: Arc<PeerHealth> = Arc::default();
    let provider = StaticSources::new(vec![
        candidate(src_a.clone(), ledger_a, 0xA1, None),
        candidate(src_b, ledger_b, 0xB2, None),
    ])?;
    let started = tokio::time::Instant::now();
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            health: Arc::clone(&health),
            ..Knobs::lanes(2)
        },
    )
    .await?;
    assert!(
        started.elapsed() < Duration::from_mins(1),
        "the watchdog, not the hour-long wedge, ended lane a: {:?}",
        started.elapsed()
    );

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "assembled byte-identical after the wedged source was reassigned"
    );
    assert!(
        src_a.delivered_bytes() < 8 * 1024 * 1024,
        "the wedged source must not have delivered its whole segment: {}",
        src_a.delivered_bytes()
    );
    Ok(())
}

/// A dropped acquire keeps the bytes that landed: each ingest batch is in the
/// store and present as soon as it lands, so a caller that drops the acquire
/// mid-fetch (Ctrl-C, its own stop) resumes from there.
#[tokio::test(start_paused = true)]
async fn a_dropped_acquire_keeps_landed_bytes_recorded() -> anyhow::Result<()> {
    let data = blob(32 * 1024 * 1024);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    // Each lane delivers the first 4 MiB of its half, then sleeps.
    let src_a = ScriptedSource::new(data.clone())?
        .stall_after(4 * 1024 * 1024, Duration::from_hours(1))
        .paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?
        .stall_after(4 * 1024 * 1024, Duration::from_hours(1))
        .paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let total = src_a.total_bytes();
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_a, ledger_a, 0xA1, None),
        candidate(src_b, ledger_b, 0xB2, None),
    ])?;
    {
        let (pacer, funder) = (BudgetPacer::new(), no_funding());
        let fetch = run_acquire(&store, &provider, root, total, &pacer, &funder, 2, None);
        // Well into the stall, short of the lane watchdog.
        tokio::select! {
            fetched = fetch => panic!("wedged lanes cannot finish: {fetched:?}"),
            () = tokio::time::sleep(LANE_WATCHDOG.saturating_sub(Duration::from_secs(2))) => {}
        }
    }

    let recorded = ranges_content_len(&store.present_ranges().await?, total);
    let landed = 2 * ClientRangedStore::checkpointed_len(4 * 1024 * 1024);
    assert!(
        recorded >= landed,
        "both lanes' landed checkpoints are recorded: {recorded}, want at least {landed}"
    );
    assert!(recorded < total);
    Ok(())
}

/// A freed worker with nothing to steal PARKS rather than ending, so it is
/// still there to take over when a peer faults moments later.
///
/// Shape: a 16 MiB blob splits into two 8 MiB segments, both below the 16 MiB
/// `MIN_SPLIT_SIZE`, so the fast worker's `pick` finds nothing splittable:
/// the routine end-of-fetch condition. The slow worker then faults and
/// re-queues its remainder, which the parked worker takes.
#[tokio::test]
async fn a_parked_worker_takes_over_a_later_faulted_peers_remainder() -> anyhow::Result<()> {
    let data = blob(16 * 1024 * 1024);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    // A: holds back long enough for B to finish its own segment and find
    // nothing worth stealing, then delivers a prefix and faults.
    let src_a = ScriptedSource::new(data.clone())?
        .slow_to_start(Duration::from_millis(400))
        .with_fault_after(2 * 1024 * 1024, || anyhow::anyhow!("scripted fault"))
        .paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let total = src_a.total_bytes();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_a, ledger_a, 0xA1, None),
        candidate(src_b, ledger_b, 0xB2, None),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        2,
        None,
    )
    .await?;

    store.finalize().await?;
    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "the parked worker covered the faulted peer's remainder"
    );
    Ok(())
}

/// A `WindowPacer` + `ConsumptionPacing` bounds a lane to one read-ahead
/// window ahead of an injected consumer cursor: the fetch parks when the
/// window fills and only proceeds as the cursor advances via the pacing hook.
#[tokio::test]
async fn window_pacing_gates_a_lane_on_the_consumer_cursor() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::driver::{PacingWait, WaitReason};
    use crate::pacer::{DownstreamFrontier, WindowPacer};

    /// Stands in for the consumer reading one window's worth: it bumps the
    /// shared cursor and resolves immediately, so the test is deterministic.
    struct BumpConsumer {
        cursor: Arc<AtomicU64>,
        by: u64,
    }
    impl PacingWait for BumpConsumer {
        fn wait(
            &self,
            _observed: DownstreamFrontier,
            _reason: WaitReason,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            self.cursor.fetch_add(self.by, Ordering::SeqCst);
            Box::pin(async {})
        }
    }

    let data = blob(4 * 1024 * 1024); // several windows long
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger));
    let root = src.root();
    let total = src.total_bytes();
    let (store, dir) = fresh_store(root, total);

    let window = 1024 * 1024;
    let pacer = WindowPacer::new(window);
    let cursor = Arc::new(AtomicU64::new(0));
    let reader = {
        let cursor = Arc::clone(&cursor);
        move || DownstreamFrontier {
            served_paid: cursor.load(Ordering::SeqCst),
            serve_demand: 0,
        }
    };
    let hook = BumpConsumer {
        cursor: Arc::clone(&cursor),
        by: window,
    };
    let pacing = ConsumptionPacing {
        downstream: &reader,
        pacing_wait: &hook,
    };

    let provider = StaticSources::new(vec![candidate(src, ledger, 0xA1, None)])?;
    run_acquire_with(
        &store,
        &provider,
        root,
        &pacer,
        &no_funding(),
        Knobs {
            pacing: Some(&pacing),
            ..Knobs::lanes(1)
        },
    )
    .await?;
    store.finalize().await?;

    assert_eq!(
        std::fs::read(dir.path().join("b"))?,
        data,
        "byte-identical under window pacing"
    );
    assert!(
        cursor.load(Ordering::SeqCst) >= 2 * window,
        "the window must have parked the lane and been unstuck by the consumer \
         hook (cursor={})",
        cursor.load(Ordering::SeqCst)
    );
    Ok(())
}

// ---- acquire over a SourceSet ----

/// The reported bug: one holder, one reset, then it recovers.
#[tokio::test(start_paused = true)]
async fn one_source_one_reset_then_recovery_completes() -> anyhow::Result<()> {
    let data = blob(8 * 1024 * 1024);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&ledger))
        .fault_once_after(64 * 1024, || anyhow::anyhow!("connection reset"));
    let (root, total) = (src.root(), src.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(src.clone(), ledger, 0xA1, None)])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        src.opened_ranges().len() >= 2,
        "the source faulted once and was reopened: {:?}",
        src.opened_ranges()
    );
    Ok(())
}

/// A lone source that stalls mid-blob trips the lane watchdog, cools, and is
/// opened again from the gap until the blob is whole. Each reader wedges after
/// 6 MiB of wire bytes, so the 12 MiB blob takes two stalls and three opens.
/// The store is in memory and does its work on the test's runtime, so the
/// paused clock does not run ahead of it, and each reopen comes at a fixed
/// virtual time: the first-byte grace and one lane watchdog window after the
/// last open, plus the first cooldown. A loop that waits past the cooldown
/// for another timer reopens later than that.
#[tokio::test(start_paused = true)]
async fn a_lone_stalled_source_recovers_after_it_cools() -> anyhow::Result<()> {
    /// Over three times the expected 84 s, and well short of the source's
    /// 1 h stall, after which a wedged reader delivers on its own.
    const RECOVERY_BOUND: Duration = Duration::from_mins(5);
    let data = blob(12 * 1024 * 1024);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(data.clone())?
        .stall_after(6 * 1024 * 1024, Duration::from_hours(1))
        .paying(Arc::clone(&ledger));
    let (root, total) = (src.root(), src.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(src.clone(), ledger, 0xA1, None)])?;
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let fetch = run_acquire(&store, &provider, root, total, &pacer, &funder, 4, None);
    tokio::time::timeout(RECOVERY_BOUND, fetch)
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "the lone stalled source did not finish the blob within {RECOVERY_BOUND:?} of \
                 virtual time; opens: {:?}",
                src.opened_ranges()
            )
        })??;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    // Each reopen starts at the store's first missing byte, past the last
    // open's: a reopen at or before it would pull the landed prefix again.
    let legs = src.timeline();
    assert!(
        legs.len() >= 2
            && legs
                .iter()
                .zip(legs.iter().skip(1))
                .all(|(last, next)| next.0 > last.0),
        "the source stalled and was reopened from the gap: {legs:?}"
    );
    // A stalled reader trips the watchdog after the first-byte grace and one
    // more window, and the source is usable again one cooldown later.
    let reopen_by = super::FIRST_BYTE_GRACE + LANE_WATCHDOG + crate::health::COOL_BASE;
    for (last, next) in legs.iter().zip(legs.iter().skip(1)) {
        let waited = next.1 - last.1;
        assert!(
            waited <= reopen_by,
            "the source was reopened {waited:?} after its last open, past the \
             {reopen_by:?} its stall and cooldown take: the loop waited past the cooldown"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_reserve_source_joins_when_a_lane_cools() -> anyhow::Result<()> {
    let data = blob(8 * 1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .with_fault_after(64 * 1024, || anyhow::anyhow!("reset"));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(a.clone(), la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        1,
        None,
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(b.delivered_bytes() > 0, "the reserve source took over");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_cheaper_source_takes_over_after_one_is_priced_out() -> anyhow::Result<()> {
    // Source A refuses with Unfunded on open; B serves.
    let data = blob(4 * 1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .with_fault_after(0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
        });
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        1,
        None,
    )
    .await?;
    assert!(b.delivered_bytes() > 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn every_source_priced_out_stops_with_the_top_up_remedy() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data)?
        .paying(Arc::clone(&la))
        .with_fault_after(0, || {
            anyhow::Error::new(PoolExhausted {
                gap_start: 0,
                gap_len: 1,
            })
        });
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    let err = run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(
        err.downcast_ref::<NoAffordableSource>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// A node's `SpendingCapExhausted` refusal acts as `Unfunded` from that
/// node whatever the pool's own accounting says (ADR 005 §`VoucherRejected`
/// semantics): a lying node costs at most one funding recovery step, never
/// the fetch. With no top-up left, the acquire stops "funding needed",
/// whether or not the deposit was spent outside the loop
/// ([`Funder::pool_spent`]).
#[tokio::test(start_paused = true)]
async fn a_cap_refusal_acts_as_unfunded_from_its_node() -> anyhow::Result<()> {
    let deposit = U256::from(1_000_000_000u64);
    for (outside, genuine) in [(U256::ZERO, true), (deposit, true)] {
        let la = Arc::new(PoolLedger::new(Cumulative::default()));
        let a = ScriptedSource::new(blob(1024 * 1024))?
            .paying(Arc::clone(&la))
            .with_fault_after(0, || {
                anyhow::Error::new(UpstreamVoucherRejected {
                    reason: decdn_protocol::client::VoucherRejectReason::SpendingCapExhausted,
                    bundle: None,
                })
            });
        let (root, total) = (a.root(), a.total_bytes());
        let (store, _dir) = fresh_store(root, total);
        let ctx = Arc::new(Mutex::new(ctx_with(0xA1, deposit)));
        let provider = StaticSources::new(vec![candidate_ctx(a, la, ctx, None)])?;
        let funder = no_funding().with_pool_spent(outside);
        let err = run_acquire(
            &store,
            &provider,
            root,
            total,
            &BudgetPacer::new(),
            &funder,
            1,
            None,
        )
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("outside spend {outside}: must stop"))?;
        assert_eq!(
            err.downcast_ref::<NoAffordableSource>().is_some(),
            genuine,
            "outside spend {outside}: {err:#}"
        );
    }
    Ok(())
}

/// A lane build that may have escrowed USDC no record credits ends the
/// acquire at once. Any other build fault retries with backoff, and a retry
/// here would escrow again.
#[tokio::test(start_paused = true)]
async fn a_lane_build_that_may_have_escrowed_ends_the_acquire() -> anyhow::Result<()> {
    struct EscrowingBuild(StaticSources<ScriptedSource>);

    impl crate::SourceProvider for EscrowingBuild {
        type Source = ScriptedSource;

        fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
            self.0.discover(hash)
        }

        fn connect<'a>(
            &'a self,
            _holder: &'a crate::Holder,
            _ended: &'a tokio_util::sync::CancellationToken,
        ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
            Box::pin(async { Err(late_escrow(0xab)) })
        }
    }

    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data)?.paying(Arc::clone(&la));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = EscrowingBuild(StaticSources::new(vec![candidate(a, la, 0xA1, None)])?);
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.0.holders());
    // A retried build would run until this gives up instead.
    let stop = StopPolicy::new(false, Some(Duration::from_mins(5)), Arc::default());
    let gate = recovery_gate();
    let err = acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 1,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
    assert!(
        format!("{err:#}").contains("escrowed but untracked"),
        "{err:#}"
    );
    Ok(())
}

/// Acquire the whole `root` blob from `provider`'s holders through `funder`,
/// under `gate`.
async fn acquire_under<S: BlobSource>(
    store: &ClientRangedStore,
    provider: &StaticSources<S>,
    root: [u8; 32],
    funder: &FakeFunder,
    gate: &RecoveryGate,
) -> anyhow::Result<()> {
    acquire_among(store, provider, provider.holders(), root, funder, gate).await
}

/// [`acquire_under`] from the given `holders`.
async fn acquire_among<P: crate::SourceProvider>(
    store: &ClientRangedStore,
    provider: &P,
    holders: Vec<crate::Holder>,
    root: [u8; 32],
    funder: &FakeFunder,
    gate: &RecoveryGate,
) -> anyhow::Result<()> {
    let total = store.total_bytes();
    let mut set = SourceSet::new(provider, root, Arc::default(), holders);
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    acquire(
        AcquireTarget {
            store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder,
            recovery: gate,
            credentials: None,
            max_lanes: 4,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await
}

fn dry_lane() -> anyhow::Error {
    anyhow::Error::new(PoolExhausted {
        gap_start: 0,
        gap_len: 1,
    })
}

/// ADR 003 § Funding recovery: the first step of a fetch is free, but a
/// source that stays priced out with no newly verified byte since that step
/// gets no second one. The fetch ends "funding needed" after exactly one
/// funding call.
#[tokio::test(start_paused = true)]
async fn no_verified_byte_since_the_last_step_ends_funding_needed() -> anyhow::Result<()> {
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(blob(1024 * 1024))?
        .paying(Arc::clone(&la))
        .with_fault_after(0, dry_lane);
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::MAX));
    let gate = RecoveryGate::with_settle(Duration::ZERO);
    let err = acquire_under(&store, &provider, root, &funder, &gate)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(
        err.downcast_ref::<NoAffordableSource>().is_some(),
        "{err:#}"
    );
    assert!(
        format!("{err:#}").contains("no byte was verified"),
        "{err:#}"
    );
    assert_eq!(funder.calls().len(), 1, "one step, then the progress rule");
    Ok(())
}

/// A source that delivers verified bytes before each exhaustion earns a step
/// each time: a long fetch that pays for real bytes and drains the pool again
/// recovers again, and finishes.
#[tokio::test(start_paused = true)]
async fn verified_bytes_since_the_last_step_allow_another() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .fault_times_after(2, 64 * 1024, dry_lane);
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    let funder = FakeFunder::scripted(vec![
        Recovery::ToppedUp(U256::from(u128::MAX) + U256::from(1u8)),
        Recovery::ToppedUp(U256::from(u128::MAX) + U256::from(2u8)),
    ]);
    let gate = RecoveryGate::with_settle(Duration::ZERO);
    acquire_under(&store, &provider, root, &funder, &gate).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(funder.calls().len(), 2, "one step per drain");
    Ok(())
}

/// A step that settles (the pool already holds its deposit, and the sources
/// have not seen it yet) leaves the deposit where it is, and still asks the
/// priced-out source again: its refusal was its stale view of the pool.
#[tokio::test(start_paused = true)]
async fn a_settling_step_asks_the_priced_out_source_again() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .fault_once_after(0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
        });
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    // The deposit the context already holds: nothing rises.
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::from(u128::MAX)));
    acquire_under(&store, &provider, root, &funder, &RecoveryGate::new()).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(funder.calls().len(), 1, "one settling step");
    Ok(())
}

/// A source that still refuses the pool's funding once a settling step's
/// window ends, with no byte verified, ends the fetch "funding needed": one
/// step, no second one, and no wait past the window.
#[tokio::test(start_paused = true)]
async fn a_refusal_that_outlasts_a_settling_step_ends_funding_needed() -> anyhow::Result<()> {
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(blob(1024 * 1024))?
        .paying(Arc::clone(&la))
        .with_fault_after(0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
        });
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    // The deposit the context already holds: nothing rises.
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::from(u128::MAX)));
    let started = tokio::time::Instant::now();
    let err = acquire_under(&store, &provider, root, &funder, &RecoveryGate::new())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(
        err.downcast_ref::<NoAffordableSource>().is_some(),
        "{err:#}"
    );
    assert!(
        format!("{err:#}").contains("no byte was verified"),
        "{err:#}"
    );
    assert_eq!(funder.calls().len(), 1, "one settling step");
    let waited = started.elapsed();
    assert!(
        waited >= crate::recovery::RECOVERY_SETTLE && waited < 2 * crate::recovery::RECOVERY_SETTLE,
        "the fetch ends with the settle window: {waited:?}"
    );
    Ok(())
}

/// A pool that no longer accepts funds is replaced, and the acquire ends this
/// pass with the replacement so the caller runs the remaining work against
/// the new pool.
#[tokio::test(start_paused = true)]
async fn a_replaced_pool_ends_the_pass_with_the_replacement() -> anyhow::Result<()> {
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(blob(1024 * 1024))?
        .paying(Arc::clone(&la))
        .with_fault_after(0, dry_lane);
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    let replaced = crate::PoolReplaced {
        closed: B256::repeat_byte(1),
        opened: B256::repeat_byte(2),
    };
    let funder = FakeFunder::new(Recovery::Replaced(replaced));
    let err = acquire_under(&store, &provider, root, &funder, &RecoveryGate::new())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert_eq!(err.downcast_ref::<crate::PoolReplaced>(), Some(&replaced));
    Ok(())
}

/// One node's `Unfunded` refusal while another node serves never triggers a
/// funding recovery step: the refusal scopes to that node.
#[tokio::test(start_paused = true)]
async fn one_unfunded_node_beside_a_serving_one_takes_no_step() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .with_fault_after(0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
        });
    let b = ScriptedSource::new(data)?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
    ])?;
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::MAX));
    acquire_under(&store, &provider, root, &funder, &RecoveryGate::new()).await?;
    assert!(b.delivered_bytes() > 0);
    assert!(funder.calls().is_empty(), "no step while a node serves");
    Ok(())
}

/// An entry two running lanes cover between them is not uncovered, even
/// though neither covers it whole.
#[test]
fn an_entry_covered_only_by_two_lanes_together_is_not_uncovered() -> anyhow::Result<()> {
    use std::collections::VecDeque;

    use decdn_bao_range::align_range;

    use super::Work;

    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let both_blocks = align_range(0, total, total)?;
    let mut work = Work::new(VecDeque::from(vec![both_blocks]), [0; 32], false);
    let a = work.add_lane(Some(cov(2, &[0])), total);
    let b = work.add_lane(Some(cov(2, &[1])), total);
    assert!(!work.uncovered(total), "a and b cover it between them");
    work.park(b);
    assert!(work.uncovered(total), "block 1 has no running lane");
    work.revive(b);
    work.park(a);
    assert!(work.uncovered(total), "block 0 has no running lane");
    Ok(())
}

/// A lane still connecting or building covers its holder's blocks for
/// discovery: a range only such a lane covers is not uncovered, and a range
/// neither a running nor a building lane covers is.
#[test]
fn a_building_lane_covers_its_blocks_for_discovery() -> anyhow::Result<()> {
    use std::collections::VecDeque;

    use decdn_bao_range::align_range;

    use super::Work;

    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let both_blocks = align_range(0, total, total)?;
    let mut work = Work::new(VecDeque::from(vec![both_blocks]), [0; 32], false);
    assert!(work.uncovered_beside(total, &[]), "no lane at all");
    assert!(
        work.uncovered_beside(total, &[cov(2, &[0])]),
        "block 1 has no running or building lane"
    );
    assert!(
        !work.uncovered_beside(total, &[cov(2, &[0]), cov(2, &[1])]),
        "two building lanes cover it between them"
    );
    assert!(
        !work.uncovered_beside(total, &[Coverage::full(2)]),
        "a building lane holds the whole blob"
    );
    let a = work.add_lane(Some(cov(2, &[0])), total);
    assert!(
        !work.uncovered_beside(total, &[cov(2, &[1])]),
        "a running lane and a building lane cover it between them"
    );
    work.park(a);
    assert!(
        work.uncovered_beside(total, &[cov(2, &[1])]),
        "a parked lane covers nothing"
    );
    Ok(())
}

/// A lane barred from pull-through is never handed a range outside its
/// coverage, and still takes the ranges it covers. Lifting the bar hands
/// it the uncovered range again.
#[test]
fn a_barred_lane_takes_only_what_it_covers() -> anyhow::Result<()> {
    use std::collections::VecDeque;

    use decdn_bao_range::align_range;

    use super::{Picked, Work};

    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let in_block0 = align_range(0, DISCOVERY_BLOCK_BYTES, total)?;
    let in_block1 = align_range(DISCOVERY_BLOCK_BYTES, DISCOVERY_BLOCK_BYTES, total)?;
    let mut work = Work::new(VecDeque::from(vec![in_block1, in_block0]), [0; 32], false);
    let a_cov = cov(2, &[0]);
    let a = work.add_lane(Some(a_cov.clone()), total);
    let b = work.add_lane(Some(cov(2, &[1])), total);
    work.park(b);
    work.set_no_uncovered(a, true);
    let missing = [(0, total)];

    assert!(
        work.has_work_for(None, &a_cov, total, false),
        "block 0 is a's"
    );
    let first = work.pick(a, total, &a_cov, true, &missing)?;
    assert!(
        first.is_some_and(|p| p.range.fetch_start() == 0 && !p.uncovered),
        "a takes the block it covers"
    );
    work.clear(a)?;
    assert!(
        !work.has_work_for(None, &a_cov, total, false),
        "only block 1 is left"
    );
    assert_eq!(
        work.growth_wanted(total, |_| false).len(),
        1,
        "the idle barred lane does not take block 1"
    );
    assert!(
        work.pick(a, total, &a_cov, true, &missing)?.is_none(),
        "a barred lane takes no uncovered range"
    );

    work.set_no_uncovered(a, false);
    let Some(Picked {
        range, uncovered, ..
    }) = work.pick(a, total, &a_cov, true, &missing)?
    else {
        anyhow::bail!("an unbarred lane takes the uncovered range");
    };
    assert_eq!(range.fetch_start(), DISCOVERY_BLOCK_BYTES);
    assert!(uncovered);
    Ok(())
}

/// #2281: narrowing a discovered lane's coverage reaches its extra workers and
/// leaves a whole-blob lane alone, and widening it again when a block's
/// drop ends hands the lane the block's range once more.
#[test]
fn set_coverage_narrows_and_restores_a_discovered_lane_and_its_extras() -> anyhow::Result<()> {
    use std::collections::VecDeque;

    use decdn_bao_range::align_range;

    use super::Work;

    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let in_block1 = align_range(DISCOVERY_BLOCK_BYTES, DISCOVERY_BLOCK_BYTES, total)?;
    let mut work = Work::new(VecDeque::from(vec![in_block1]), [0; 32], false);
    let a = work.add_lane(Some(cov(2, &[0, 1])), total);
    let x = work.add_extra(a);
    let b = work.add_lane(None, total);
    let covers1 = |work: &Work, slot: usize| work.coverage.get(slot).is_some_and(|c| c.covers(1));

    work.set_coverage(a, &cov(2, &[0]));
    assert!(
        !covers1(&work, a) && !covers1(&work, x),
        "lane and extra narrow"
    );
    work.set_coverage(b, &cov(2, &[0]));
    assert!(covers1(&work, b), "a whole-blob lane keeps its coverage");

    work.set_coverage(a, &cov(2, &[0, 1]));
    assert!(covers1(&work, a) && covers1(&work, x), "the drop ended");
    let a_cov = cov(2, &[0, 1]);
    let picked = work.pick(a, total, &a_cov, true, &[(0, total)])?;
    assert!(
        picked.is_some_and(|p| p.range.fetch_start() == DISCOVERY_BLOCK_BYTES && !p.uncovered),
        "the restored block's range is covered work for the lane again"
    );
    Ok(())
}

/// A faulted lane's remainder that only that lane covered (#2230): once
/// the lane has stopped, no running lane covers it, so a busy lane not
/// barred from pull-through may grow for it, and its extra worker takes
/// it as an uncovered range. A barred busy lane is not asked, and its
/// extra worker takes nothing outside its coverage.
#[test]
fn a_remainder_only_the_faulted_lane_covered_goes_to_a_busy_lanes_extra() -> anyhow::Result<()> {
    use std::collections::VecDeque;

    use decdn_bao_range::align_range;

    use super::{Picked, Work};

    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let in_block0 = align_range(0, DISCOVERY_BLOCK_BYTES, total)?;
    let in_block1 = align_range(DISCOVERY_BLOCK_BYTES, DISCOVERY_BLOCK_BYTES, total)?;
    let mut work = Work::new(VecDeque::from(vec![in_block0, in_block1]), [0; 32], false);
    let (a_cov, b_cov) = (cov(2, &[0]), cov(2, &[1]));
    let a = work.add_lane(Some(a_cov.clone()), total);
    let b = work.add_lane(Some(b_cov.clone()), total);
    let missing = [(0, total)];
    let a_took = work.pick(a, total, &a_cov, true, &missing)?;
    assert!(a_took.is_some_and(|p| p.range.fetch_start() == 0));
    let b_took = work.pick(b, total, &b_cov, true, &missing)?;
    assert!(b_took.is_some_and(|p| p.range.fetch_start() == DISCOVERY_BLOCK_BYTES));

    // Lane a faults 1 MiB in: its remainder goes back, and it stops.
    let remainder = align_range(MIB, DISCOVERY_BLOCK_BYTES - MIB, total)?;
    work.clear(a)?;
    work.pending.push_back(remainder);
    work.park(a);
    assert!(
        work.uncovered(total),
        "no running lane covers the remainder"
    );

    let candidates = |work: &Work| -> Vec<Vec<usize>> {
        work.growth_wanted(total, |_| true)
            .into_iter()
            .map(|(_, lanes)| lanes)
            .collect()
    };
    work.set_no_uncovered(b, true);
    assert_eq!(
        candidates(&work),
        vec![Vec::<usize>::new()],
        "a busy lane barred from pull-through is not asked"
    );
    work.set_no_uncovered(b, false);
    assert_eq!(
        candidates(&work),
        vec![vec![b]],
        "the busy lane that does not cover the remainder is asked for it"
    );

    let extra = work.add_extra(b);
    work.set_no_uncovered(b, true);
    assert!(
        work.pick(extra, total, &b_cov, false, &[])?.is_none(),
        "the extra worker of a barred lane takes no uncovered range"
    );
    work.set_no_uncovered(b, false);
    let Some(Picked {
        range, uncovered, ..
    }) = work.pick(extra, total, &b_cov, false, &[])?
    else {
        anyhow::bail!("the extra worker takes the remainder");
    };
    assert_eq!(
        (range.fetch_start(), range.fetch_len()),
        (MIB, DISCOVERY_BLOCK_BYTES - MIB)
    );
    assert!(uncovered, "its node serves the remainder by pull-through");

    // A lane with an extra worker running is asked again for a second
    // orphan: its `LaneWiden` bounds its extra workers (#2252).
    work.pending.push_back(align_range(0, MIB, total)?);
    assert_eq!(
        candidates(&work),
        vec![vec![b]],
        "a lane running an extra stream is asked for another"
    );
    // Once the extra ends, the lane may grow again, on the same slot.
    work.clear(extra)?;
    work.end_extra(extra);
    assert_eq!(candidates(&work), vec![vec![b]]);
    let slots = work.in_flight.len();
    assert_eq!(
        work.add_extra(b),
        extra,
        "the ended extra's slot is used again"
    );
    assert_eq!(work.in_flight.len(), slots, "no slot is added");
    Ok(())
}

/// A partial holder that keeps refusing a block outside its coverage is
/// asked for it at most [`ABSENT_AFTER_NOT_FOUND`] times while its bar
/// lasts. Its node cannot serve the block by pull-through, so it is barred
/// from it, and the whole holder serves the block once its lane builds.
///
/// [`ABSENT_AFTER_NOT_FOUND`]: crate::source_set::ABSENT_AFTER_NOT_FOUND
#[tokio::test(start_paused = true)]
async fn a_partial_holder_refusing_an_uncovered_block_is_barred_from_it() -> anyhow::Result<()> {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let n = num_blocks(total);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&ledger_a))
        .refusing_blocks(&[1], || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
        });
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);
    // B's lane builds just inside the bar's time: without the bar, A
    // would be asked for block 1 again each time its cooldown ends.
    let provider = SlowBuild::new(
        StaticSources::new(vec![
            candidate(src_a.clone(), ledger_a, 0xA1, Some(cov(n, &[0]))),
            candidate(src_b.clone(), ledger_b, 0xB2, None),
        ])?,
        0xB2,
        crate::source_set::PULL_THROUGH_BAR.saturating_sub(Duration::from_secs(5)),
    );
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.lanes.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 2,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let asked = src_a
        .opened_ranges()
        .into_iter()
        .filter(|&(start, _)| start >= DISCOVERY_BLOCK_BYTES)
        .count();
    assert!(
        (1..=3).contains(&asked),
        "A was asked for block 1 {asked} times"
    );
    assert!(
        src_b
            .opened_ranges()
            .iter()
            .any(|&(start, _)| start >= DISCOVERY_BLOCK_BYTES),
        "B serves block 1"
    );
    Ok(())
}

/// A covered-only set ([`SourceSet::covered_only`], the node's miss pull)
/// never asks a partial holder for a block outside its coverage, not even
/// once while the whole holder's lane builds: its node would run a miss pull
/// of its own for it (#2227).
#[tokio::test(start_paused = true)]
async fn a_covered_only_set_never_asks_a_partial_holder_outside_its_coverage() -> anyhow::Result<()>
{
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let n = num_blocks(total);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);
    // B's lane builds late, so A is idle with block 1 pending meanwhile.
    let provider = SlowBuild::new(
        StaticSources::new(vec![
            candidate(src_a.clone(), ledger_a, 0xA1, Some(cov(n, &[0]))),
            candidate(src_b.clone(), ledger_b, 0xB2, None),
        ])?,
        0xB2,
        Duration::from_secs(20),
    );
    let mut set =
        SourceSet::new(&provider, root, Arc::default(), provider.lanes.holders()).covered_only();
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 2,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        src_a
            .opened_ranges()
            .iter()
            .all(|&(start, len)| start.saturating_add(len) <= DISCOVERY_BLOCK_BYTES),
        "A is asked only inside block 0: {:?}",
        src_a.opened_ranges()
    );
    assert!(
        src_b
            .opened_ranges()
            .iter()
            .any(|&(start, _)| start >= DISCOVERY_BLOCK_BYTES),
        "B serves block 1"
    );
    Ok(())
}

/// #2281: a partial holder whose coverage claims block 1 but which refuses
/// it, as a node with a stale coverage record does, loses the block after
/// [`ABSENT_AFTER_NOT_FOUND`] refusals, rather than being asked again each
/// time its cooldown ends. Once the block is outside its coverage, the
/// pull-through bar bounds the rest, and the whole holder serves block 1
/// once its lane builds.
///
/// [`ABSENT_AFTER_NOT_FOUND`]: crate::source_set::ABSENT_AFTER_NOT_FOUND
#[tokio::test(start_paused = true)]
async fn a_partial_holder_refusing_a_covered_block_loses_it_from_its_coverage() -> anyhow::Result<()>
{
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let n = num_blocks(total);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&ledger_a))
        .refusing_blocks(&[1], || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
        });
    let src_b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);
    let provider = SlowBuild::new(
        StaticSources::new(vec![
            candidate(src_a.clone(), ledger_a, 0xA1, Some(cov(n, &[0, 1]))),
            candidate(src_b.clone(), ledger_b, 0xB2, None),
        ])?,
        0xB2,
        crate::source_set::PULL_THROUGH_BAR.saturating_sub(Duration::from_secs(5)),
    );
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.lanes.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 2,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    assert!(
        set.holder(Address::repeat_byte(0xA1))
            .and_then(|h| h.coverage.as_ref())
            .is_some_and(|c| !c.covers(1)),
        "block 1 left A's coverage"
    );
    let asked = src_a
        .opened_ranges()
        .into_iter()
        .filter(|&(start, len)| start + len > DISCOVERY_BLOCK_BYTES)
        .count();
    let bound = 2 * crate::source_set::ABSENT_AFTER_NOT_FOUND as usize;
    assert!(
        (1..=bound).contains(&asked),
        "A was asked for block 1 {asked} times"
    );
    assert!(
        src_b
            .opened_ranges()
            .iter()
            .any(|&(start, len)| start + len > DISCOVERY_BLOCK_BYTES),
        "B serves block 1"
    );
    Ok(())
}

/// A sole partial holder barred from the only block left gets one trial
/// once its bar ends, and ends the item when the trial draws the bar
/// again and a discovery finds no one else, as a unanimous `NotFound`
/// does.
#[tokio::test(start_paused = true)]
async fn a_sole_barred_partial_holder_ends_only_the_item() -> anyhow::Result<()> {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(blob(total as usize))?
        .paying(Arc::clone(&ledger))
        .refusing_blocks(&[1], || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
        });
    let root = src.root();
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(
        src.clone(),
        ledger,
        0xA1,
        Some(cov(num_blocks(total), &[0])),
    )])?;
    let err = run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        1,
        None,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(err.downcast_ref::<NoSourceHasBlob>().is_some(), "{err:#}");
    assert!(err.downcast_ref::<UpstreamRefused>().is_some(), "{err:#}");
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Item));
    let asked = src
        .opened_ranges()
        .into_iter()
        .filter(|&(start, _)| start >= DISCOVERY_BLOCK_BYTES)
        .count();
    assert_eq!(
        asked,
        2 * crate::source_set::ABSENT_AFTER_NOT_FOUND as usize,
        "asked for block 1 until barred, then again after the bar ended"
    );
    Ok(())
}

/// A pull-through target (not a discovered holder) that keeps saying
/// `NotFound` ends the item, and the stop carries the refusal.
#[tokio::test(start_paused = true)]
async fn unanimous_not_found_ends_only_the_item() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data)?
        .paying(Arc::clone(&la))
        .with_fault_after(0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
        });
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?.undiscovered();
    let err = run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(err.downcast_ref::<NoSourceHasBlob>().is_some(), "{err:#}");
    assert!(err.downcast_ref::<UpstreamRefused>().is_some(), "{err:#}");
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Item));
    Ok(())
}

/// A sole discovered holder that says `NotFound` twice (a load shed, say) and
/// then serves completes the fetch: its `NotFound` only cools it.
#[tokio::test(start_paused = true)]
async fn a_discovered_holder_saying_not_found_twice_then_serving_completes() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .fault_times_after(2, 0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
        });
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        4,
        None,
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok(())
}

/// Static lanes, one of whose builds takes `delay` and sets `built` when
/// it finishes: a lane build in the middle of an on-chain top-up. Each slow
/// build records whether its fetch had ended as it started and as it
/// finished, in `ends`.
struct SlowBuild {
    lanes: StaticSources<ScriptedSource>,
    slow: Address,
    delay: Duration,
    built: std::sync::atomic::AtomicBool,
    ends: Mutex<Vec<(bool, bool)>>,
}

impl SlowBuild {
    /// `lanes`, the build of `slow`'s lane taking `delay`.
    fn new(lanes: StaticSources<ScriptedSource>, slow: u8, delay: Duration) -> Self {
        Self {
            lanes,
            slow: Address::repeat_byte(slow),
            delay,
            built: std::sync::atomic::AtomicBool::new(false),
            ends: Mutex::default(),
        }
    }

    /// For each slow build, whether its fetch had ended as it started and as
    /// it finished.
    fn ends(&self) -> Vec<(bool, bool)> {
        self.ends
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl crate::SourceProvider for SlowBuild {
    type Source = ScriptedSource;

    fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.lanes.discover(hash)
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        let slow = holder.provider == self.slow;
        Box::pin(async move {
            if slow {
                let at_start = ended.is_cancelled();
                tokio::time::sleep(self.delay).await;
                self.built.store(true, std::sync::atomic::Ordering::SeqCst);
                self.ends
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push((at_start, ended.is_cancelled()));
            }
            self.lanes.connect(holder, ended).await
        })
    }
}

/// A lane build still in flight when the loop decides to return is awaited,
/// not dropped mid-way. Its fetch ends as the drain starts (#2513), so a build
/// that reaches its `openPool` or `topUp` there sends none.
#[tokio::test(start_paused = true)]
async fn a_lane_build_in_flight_is_awaited_before_acquire_returns() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&la));
    let b = ScriptedSource::new(data)?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = SlowBuild::new(
        StaticSources::new(vec![
            candidate(a, la, 0xA1, None),
            candidate(b, lb, 0xB2, None),
        ])?,
        0xB2,
        Duration::from_secs(5),
    );
    acquire_over(&store, &provider, provider.lanes.holders(), root, 2).await?;
    assert!(
        provider.built.load(std::sync::atomic::Ordering::SeqCst),
        "the slow build ran to its end before acquire returned"
    );
    assert_eq!(
        provider.ends(),
        [(false, true)],
        "the build started in the fetch and ended in the drain"
    );
    Ok(())
}

/// #2513: each acquire's builds serve that acquire's fetch. A provider that
/// serves a second acquire, as one fetch's lanes serve a re-fetch after a
/// hash mismatch, builds under a fetch that has not ended.
#[tokio::test(start_paused = true)]
async fn each_acquire_gives_its_builds_a_fresh_fetch_end() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&la));
    let b = ScriptedSource::new(data)?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let provider = SlowBuild::new(
        StaticSources::new(vec![
            candidate(a, la, 0xA1, None),
            candidate(b, lb, 0xB2, None),
        ])?,
        0xB2,
        Duration::from_secs(5),
    );
    let (store, _dir) = fresh_store(root, total);
    acquire_over(&store, &provider, provider.lanes.holders(), root, 2).await?;
    // The static lanes are spent, so this acquire builds no lane and gives
    // up. Its slow builds still start, once per retry.
    let (store, _dir) = fresh_store(root, total);
    let again = acquire_over(&store, &provider, provider.lanes.holders(), root, 2).await;
    assert!(again.is_err(), "no lane serves the second acquire");
    let ends = provider.ends();
    assert!(
        ends.len() >= 2,
        "each acquire built the slow lane: {ends:?}"
    );
    assert!(
        ends.iter().all(|(at_start, _)| !at_start),
        "no build started after its own fetch ended: {ends:?}"
    );
    Ok(())
}

/// One lane build that ends late: the build for `byte`'s provider ends with
/// `fail` after `delay`, and sets `ended` as it does.
struct LateBuild {
    byte: u8,
    delay: Duration,
    fail: fn() -> anyhow::Error,
    ended: std::sync::atomic::AtomicBool,
}

/// A build for the lane of `byte`'s provider that ends with `fail` after
/// `delay`.
fn late_build(byte: u8, delay: Duration, fail: fn() -> anyhow::Error) -> LateBuild {
    LateBuild {
        byte,
        delay,
        fail,
        ended: std::sync::atomic::AtomicBool::new(false),
    }
}

/// Static lanes, the `late` ones of which build late and fail: lane builds
/// still in flight as the fetch ends.
struct LateBuilds {
    lanes: StaticSources<ScriptedSource>,
    late: Vec<LateBuild>,
}

impl crate::SourceProvider for LateBuilds {
    type Source = ScriptedSource;

    fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.lanes.discover(hash)
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        let late = self
            .late
            .iter()
            .find(|late| Address::repeat_byte(late.byte) == holder.provider);
        Box::pin(async move {
            let Some(late) = late else {
                return self.lanes.connect(holder, ended).await;
            };
            tokio::time::sleep(late.delay).await;
            late.ended.store(true, std::sync::atomic::Ordering::SeqCst);
            Err((late.fail)())
        })
    }
}

/// The error a late lane build reports when its top-up mined but its local
/// record was not written: tx `0x<tx>…`.
fn late_escrow(tx: u8) -> anyhow::Error {
    crate::buyer_pool::escrowed_but_untracked(
        "pool 0x01 topped up by 5 µUSDC",
        alloy::primitives::TxHash::repeat_byte(tx),
        "disk full",
    )
}

/// The tx hash [`late_escrow`]`(tx)` names, as its error text spells it.
fn late_escrow_tx(tx: u8) -> String {
    alloy::primitives::TxHash::repeat_byte(tx).to_string()
}

/// Acquire `a`'s blob, which pays `la`, beside a lane for each of `late`
/// whose build ends late. The stop policy gives up after `give_up_after`.
/// Returns the acquire's result and, for each late build, whether it ended
/// before the acquire returned.
async fn acquire_with_late_builds(
    a: ScriptedSource,
    la: Arc<PoolLedger>,
    late: Vec<LateBuild>,
    give_up_after: Duration,
) -> anyhow::Result<(anyhow::Result<()>, Vec<bool>)> {
    let stop = StopPolicy::new(false, Some(give_up_after), Arc::default());
    acquire_with_late_builds_halted(a, la, late, &stop, None).await
}

/// [`acquire_with_late_builds`] on `stop`, which a sibling entry halts
/// `halt_after` into the acquire, when given.
async fn acquire_with_late_builds_halted(
    a: ScriptedSource,
    la: Arc<PoolLedger>,
    late: Vec<LateBuild>,
    stop: &StopPolicy,
    halt_after: Option<Duration>,
) -> anyhow::Result<(anyhow::Result<()>, Vec<bool>)> {
    let (root, total) = (a.root(), a.total_bytes());
    let mut lanes = vec![candidate(a, la, 0xA1, None)];
    for build in &late {
        let source = ScriptedSource::new(blob(1024 * 1024))?;
        let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
        lanes.push(candidate(source, ledger, build.byte, None));
    }
    let max_lanes = lanes.len();
    let (store, _dir) = fresh_store(root, total);
    let provider = LateBuilds {
        lanes: StaticSources::new(lanes)?,
        late,
    };
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.lanes.holders());
    let gate = recovery_gate();
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let halt = async {
        if let Some(after) = halt_after {
            tokio::time::sleep(after).await;
            stop.halt();
        }
    };
    let ranges = [(0, total)];
    let env = AcquireEnv {
        pacer: &pacer,
        funder: &funder,
        recovery: &gate,
        credentials: None,
        max_lanes,
        stop,
        on_progress: None,
        ledgers: None,
        pacing: None,
        max_blob_bytes: 0,
        run: None,
        min_throughput_bps: None,
    };
    let target = AcquireTarget {
        store: &store,
        hash: root,
        total_bytes: ProvenSize::assume_for_tests(total),
        ranges: &ranges,
    };
    let (result, ()) = tokio::join!(acquire(target, &mut set, &env), halt);
    let ended = provider
        .late
        .iter()
        .map(|build| build.ended.load(std::sync::atomic::Ordering::SeqCst))
        .collect();
    Ok((result, ended))
}

/// A healthy 1 MiB lane A that delivers the whole blob at once.
fn delivering_lane() -> anyhow::Result<(ScriptedSource, Arc<PoolLedger>)> {
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(blob(1024 * 1024))?.paying(Arc::clone(&la));
    Ok((a, la))
}

/// A lane build that may have escrowed USDC no record credits after the
/// fetch completed fails the acquire: the funds moved and nothing else names
/// the tx, so a success would hide them.
#[tokio::test(start_paused = true)]
async fn a_late_lane_build_that_escrowed_fails_a_completed_acquire() -> anyhow::Result<()> {
    let (a, la) = delivering_lane()?;
    let late = vec![late_build(0xB2, Duration::from_secs(5), || {
        late_escrow(0xab)
    })];
    let (result, ended) = acquire_with_late_builds(a, la, late, Duration::from_hours(1)).await?;
    assert_eq!(ended, [true], "the late build ended in the drain");
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("the late escrow must fail the acquire"))?;
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
    assert!(
        err.downcast_ref::<crate::fault::LaneBuildFault>().is_some(),
        "{err:#}"
    );
    let tx = late_escrow_tx(0xab);
    assert!(format!("{err:#}").contains(&tx), "the tx is named: {err:#}");
    Ok(())
}

/// A lane build that fails after the fetch completed for any reason but a
/// possible untracked escrow leaves the acquire's success standing, even when
/// the failure is fatal on its own: the fetch no longer needs the lane.
#[tokio::test(start_paused = true)]
async fn a_late_lane_build_that_fails_otherwise_leaves_the_acquire_ok() -> anyhow::Result<()> {
    let fatal = || {
        anyhow::Error::new(crate::BlobTooLarge {
            reached: 2,
            ceiling: 1,
        })
    };
    assert!(
        matches!(
            classify(&anyhow::Error::new(crate::fault::LaneBuildFault(fatal()))),
            Fault::Fatal(_)
        ),
        "the second case is a fatal lane build"
    );
    let fails: [fn() -> anyhow::Error; 2] = [|| anyhow::anyhow!("rpc timed out"), fatal];
    for fail in fails {
        let (a, la) = delivering_lane()?;
        let late = vec![late_build(0xB2, Duration::from_secs(5), fail)];
        let (result, ended) =
            acquire_with_late_builds(a, la, late, Duration::from_hours(1)).await?;
        assert_eq!(ended, [true], "the late build ended in the drain");
        result?;
    }
    Ok(())
}

/// A late lane build's possible untracked escrow wins over a fetch that gave
/// up: a [`GaveUp`] the caller could still downcast tells it a re-run is
/// safe, and that re-run escrows again. The give-up survives as text.
#[tokio::test(start_paused = true)]
async fn a_late_lane_build_that_escrowed_wins_over_a_give_up() -> anyhow::Result<()> {
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(blob(1024 * 1024))?
        .with_fault_after(0, || anyhow::anyhow!("scripted immediate fault"))
        .paying(Arc::clone(&la));
    // The build outlives the 1 min give-up and ends well inside the drain.
    let late = vec![late_build(0xB2, Duration::from_secs(75), || {
        late_escrow(0xab)
    })];
    let (result, ended) = acquire_with_late_builds(a, la, late, Duration::from_mins(1)).await?;
    assert_eq!(ended, [true], "the late build ended in the drain");
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a fetch with no verified byte must stop"))?;
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
    assert!(
        err.downcast_ref::<crate::fault::LaneBuildFault>().is_some(),
        "{err:#}"
    );
    assert!(err.downcast_ref::<GaveUp>().is_none(), "{err:#}");
    let text = format!("{err:#}");
    let tx = late_escrow_tx(0xab);
    assert!(text.contains(&tx), "the tx is named: {text}");
    let gave_up = GaveUp {
        idle: Duration::from_mins(1),
    };
    assert!(
        text.contains(&gave_up.to_string()),
        "the give-up is named: {text}"
    );
    Ok(())
}

/// Every late lane build that may have escrowed USDC no record credits is
/// named, not only the first.
#[tokio::test(start_paused = true)]
async fn every_late_lane_build_that_escrowed_is_named() -> anyhow::Result<()> {
    let (a, la) = delivering_lane()?;
    let late = vec![
        late_build(0xB2, Duration::from_secs(5), || late_escrow(0xab)),
        late_build(0xC3, Duration::from_secs(10), || late_escrow(0xcd)),
    ];
    let (result, ended) = acquire_with_late_builds(a, la, late, Duration::from_hours(1)).await?;
    assert_eq!(ended, [true, true], "both late builds ended in the drain");
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("the late escrows must fail the acquire"))?;
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
    let text = format!("{err:#}");
    for tx in [0xab, 0xcd] {
        let tx = late_escrow_tx(tx);
        assert!(text.contains(&tx), "{tx} is named: {text}");
    }
    Ok(())
}

/// A late build's possible untracked escrow survives the drain's 30 s bound
/// when another build outlives it: that one drops, and the first is still
/// named.
#[tokio::test(start_paused = true)]
async fn a_late_escrow_survives_a_sibling_build_past_the_drain_bound() -> anyhow::Result<()> {
    let (a, la) = delivering_lane()?;
    let late = vec![
        late_build(0xB2, Duration::from_secs(5), || late_escrow(0xab)),
        late_build(0xC3, Duration::from_secs(120), || late_escrow(0xcd)),
    ];
    let (result, ended) = acquire_with_late_builds(a, la, late, Duration::from_hours(1)).await?;
    assert_eq!(
        ended,
        [true, false],
        "the second build dropped at the bound"
    );
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("the late escrow must fail the acquire"))?;
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
    let text = format!("{err:#}");
    let first = late_escrow_tx(0xab);
    let dropped = late_escrow_tx(0xcd);
    assert!(text.contains(&first), "the first escrow is named: {text}");
    assert!(
        !text.contains(&dropped),
        "a dropped build reports nothing: {text}"
    );
    Ok(())
}

/// #2509: a sibling entry ends the pull while a lane build is in flight. The
/// acquire stops, awaits the build, and its escrow wins over the halt.
#[tokio::test(start_paused = true)]
async fn a_halt_awaits_the_build_in_flight_and_its_escrow_wins() -> anyhow::Result<()> {
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    // A lane that never delivers, so the acquire is still running.
    let (_open, gate) = tokio::sync::watch::channel(false);
    let a = ScriptedSource::new(blob(1024 * 1024))?
        .paying(Arc::clone(&la))
        .gated_on(gate);
    let late = vec![late_build(0xB2, Duration::from_secs(5), || {
        late_escrow(0xab)
    })];
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let (result, ended) =
        acquire_with_late_builds_halted(a, la, late, &stop, Some(Duration::from_secs(1))).await?;
    assert_eq!(ended, [true], "the build ran to its end in the drain");
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a halted acquire must fail"))?;
    assert!(crate::fault::carries_untracked_escrow(&err), "{err:#}");
    let text = format!("{err:#}");
    assert!(text.contains(&late_escrow_tx(0xab)), "{text}");
    assert!(text.contains("another entry ended the pull"), "{text}");
    Ok(())
}

/// The lane builds that end together while `a` never delivers, so they land
/// in one batch inside the acquire loop: the acquire's result.
async fn acquire_with_one_batch(late: Vec<LateBuild>) -> anyhow::Result<anyhow::Result<()>> {
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let (_open, gate) = tokio::sync::watch::channel(false);
    let a = ScriptedSource::new(blob(1024 * 1024))?
        .paying(Arc::clone(&la))
        .gated_on(gate);
    let builds = late.len();
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let (result, ended) = acquire_with_late_builds_halted(a, la, late, &stop, None).await?;
    assert_eq!(ended, vec![true; builds], "every build ended in the loop");
    Ok(result)
}

/// #2508: two lane builds that end in one batch, each with a possible
/// untracked escrow, give one error that names both txs. The first escrow
/// ends the fetch; the second one is in the same batch, so the drain of late
/// builds never sees it.
#[tokio::test(start_paused = true)]
async fn every_escrow_in_one_batch_of_lane_builds_is_named() -> anyhow::Result<()> {
    let result = acquire_with_one_batch(vec![
        late_build(0xB2, Duration::from_secs(5), || late_escrow(0xab)),
        late_build(0xC3, Duration::from_secs(5), || late_escrow(0xcd)),
    ])
    .await?;
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("the escrows must fail the acquire"))?;
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
    let text = format!("{err:#}");
    for tx in [0xab, 0xcd] {
        let tx = late_escrow_tx(tx);
        assert!(text.contains(&tx), "{tx} is named: {text}");
    }
    Ok(())
}

/// #2508: a fatal lane build that is not an escrow still names a possible
/// untracked escrow in its batch, and the escrow is the error the caller
/// downcasts: a disk fault alone tells the operator to free space and re-run,
/// and that re-run escrows again.
#[tokio::test(start_paused = true)]
async fn a_fatal_build_names_an_escrow_in_its_batch() -> anyhow::Result<()> {
    let disk_full = || {
        anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::StorageFull))
            .context("seed the lane's record")
    };
    // Either build may come first in the batch.
    for builds in [
        [
            (0xB2, disk_full as fn() -> anyhow::Error),
            (0xC3, || late_escrow(0xcd)),
        ],
        [(0xB2, || late_escrow(0xcd)), (0xC3, disk_full)],
    ] {
        let late = builds
            .into_iter()
            .map(|(byte, fail)| late_build(byte, Duration::from_secs(5), fail))
            .collect();
        let err = acquire_with_one_batch(late)
            .await?
            .err()
            .ok_or_else(|| anyhow::anyhow!("the batch must fail the acquire"))?;
        assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
        assert!(crate::fault::carries_untracked_escrow(&err), "{err:#}");
        let text = format!("{err:#}");
        assert!(text.contains(&late_escrow_tx(0xcd)), "{text}");
    }
    Ok(())
}

/// #2509: an acquire whose pull a sibling already ended starts no lane build,
/// so its drain cannot meet a `topUp` that started after the halt.
#[tokio::test(start_paused = true)]
async fn a_halted_acquire_starts_no_lane_build() -> anyhow::Result<()> {
    let (a, la) = delivering_lane()?;
    let late = vec![late_build(0xB2, Duration::from_secs(5), || {
        late_escrow(0xab)
    })];
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    stop.halt();
    let (result, ended) = acquire_with_late_builds_halted(a, la, late, &stop, None).await?;
    assert_eq!(ended, [false], "the build never started");
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a halted acquire must fail"))?;
    assert!(
        err.downcast_ref::<crate::stop::Halted>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// A top-up another fetch of the run credits to a shared lane context
/// reaches this acquire: a source priced out below the new deposit is
/// usable again, so the acquire completes instead of stopping.
#[tokio::test(start_paused = true)]
async fn a_sibling_top_up_on_a_shared_lane_revives_a_priced_out_source() -> anyhow::Result<()> {
    /// Static lanes whose discovery stands in for a sibling entry: once
    /// the lane is built, each call tops up the shared lane context before
    /// it answers. A call before then leaves the deposit as it is, so the
    /// top-up lands only after the lane names the deposit.
    struct SiblingTopUp {
        lanes: StaticSources<ScriptedSource>,
        ctx: Arc<Mutex<PoolContext>>,
        built: std::sync::atomic::AtomicBool,
        top_ups: std::sync::atomic::AtomicU32,
    }

    impl crate::SourceProvider for SiblingTopUp {
        type Source = ScriptedSource;

        fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
            if self.built.load(std::sync::atomic::Ordering::SeqCst) {
                self.ctx.lock().unwrap().deposit = U256::from(200u32);
                self.top_ups
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.lanes.discover(hash)
        }

        /// The build takes a second.
        fn connect<'a>(
            &'a self,
            holder: &'a crate::Holder,
            ended: &'a tokio_util::sync::CancellationToken,
        ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let lane = self.lanes.connect(holder, ended).await;
                self.built.store(true, std::sync::atomic::Ordering::SeqCst);
                lane
            })
        }
    }

    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let ctx = Arc::new(Mutex::new(ctx_with(0xA1, U256::from(100u32))));
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .fault_once_after(0, || {
            anyhow::Error::new(PoolExhausted {
                gap_start: 0,
                gap_len: 1,
            })
        });
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = SiblingTopUp {
        lanes: StaticSources::new(vec![candidate_ctx(a, la, Arc::clone(&ctx), None)])?,
        ctx,
        built: std::sync::atomic::AtomicBool::new(false),
        top_ups: std::sync::atomic::AtomicU32::new(0),
    };
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.lanes.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_mins(5)), Arc::default());
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 1,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        provider.top_ups.load(std::sync::atomic::Ordering::SeqCst) >= 1,
        "the sibling's top-up revived the source"
    );
    Ok(())
}

/// #2296: a lane whose build refilled the pool carries the new deposit,
/// and the lanes that started before it take it on as it lands. Without
/// it, the earlier lane keeps gating on the deposit it was built with, and
/// reads a gap the refill already paid for as unaffordable.
#[tokio::test(start_paused = true)]
async fn a_refill_a_later_lane_build_made_raises_the_running_lanes() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    // A starts at once and faults, so it is still running when B lands.
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .fault_once_after(0, || anyhow::anyhow!("scripted reset"));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let before = U256::from(u64::MAX);
    let refilled = U256::from(u128::MAX);
    let a_ctx = Arc::new(Mutex::new(ctx_with(0xA1, before)));
    let provider = SlowBuild::new(
        StaticSources::new(vec![
            candidate_ctx(a, la, Arc::clone(&a_ctx), None),
            candidate_ctx(b, lb, Arc::new(Mutex::new(ctx_with(0xB2, refilled))), None),
        ])?,
        0xB2,
        Duration::from_secs(1),
    );
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.lanes.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 2,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    assert!(provider.built.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        a_ctx.lock().unwrap().deposit,
        refilled,
        "the lane built first takes on the deposit the later build read"
    );
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok(())
}

/// #2296: the raise only ever lifts a deposit. A lane whose build read an
/// older, lower row does not lower a lane a top-up already credited.
#[tokio::test(start_paused = true)]
async fn a_lane_built_on_a_lower_deposit_never_lowers_the_running_lanes() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    // A starts at once and faults, so it is still running when B lands.
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .fault_once_after(0, || anyhow::anyhow!("scripted reset"));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let before = U256::from(u128::MAX);
    let refilled = U256::from(u64::MAX);
    let a_ctx = Arc::new(Mutex::new(ctx_with(0xA1, before)));
    let provider = SlowBuild::new(
        StaticSources::new(vec![
            candidate_ctx(a, la, Arc::clone(&a_ctx), None),
            candidate_ctx(b, lb, Arc::new(Mutex::new(ctx_with(0xB2, refilled))), None),
        ])?,
        0xB2,
        Duration::from_secs(1),
    );
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.lanes.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 2,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    assert!(provider.built.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        a_ctx.lock().unwrap().deposit,
        before,
        "a later build that read a lower deposit does not lower a running lane"
    );
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok(())
}

/// An acquire that starts with no holder discovers one and completes.
#[tokio::test(start_paused = true)]
async fn an_empty_set_discovers_its_holders_and_completes() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&la));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    let mut set = SourceSet::new(&provider, root, Arc::default(), Vec::new());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 4,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn only_the_listed_ranges_are_fetched() -> anyhow::Result<()> {
    let data = blob(8 * 1024 * 1024);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data)?.paying(Arc::clone(&la));
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None)])?;
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    let mib = 1024 * 1024;
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, mib), (4 * mib, mib)],
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 4,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    assert!(
        a.opened_ranges()
            .iter()
            .all(|&(s, l)| s + l <= mib || (s >= 4 * mib && s + l <= 5 * mib)),
        "{:?}",
        a.opened_ranges()
    );
    let present = ranges_content_len(&store.present_ranges().await?, total);
    assert_eq!(present, 2 * mib, "exactly the two listed ranges landed");
    Ok(())
}

// ---- the size is proven: the first leg's proof sets the bound ----

const MIB: u64 = 1024 * 1024;

/// Honest lanes over `data`, one per provider byte in `providers`.
fn honest_lanes(
    data: &[u8],
    providers: &[u8],
) -> anyhow::Result<(Vec<ScriptedSource>, StaticSources<ScriptedSource>)> {
    let mut sources = Vec::new();
    let mut candidates = Vec::new();
    for &p in providers {
        let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
        let src = ScriptedSource::new(data.to_vec())?.paying(Arc::clone(&ledger));
        candidates.push(candidate(src.clone(), ledger, p, None));
        sources.push(src);
    }
    Ok((sources, StaticSources::new(candidates)?))
}

/// Coverage is a preference (#2225): two partial holders whose coverage
/// leaves the last block to nobody still complete the fetch. One of them
/// takes that block, served by pull-through, while the other is still on
/// its own covered block.
#[tokio::test(start_paused = true)]
async fn blocks_no_lane_covers_are_taken_by_a_partial_holder() -> anyhow::Result<()> {
    let total = 2 * DISCOVERY_BLOCK_BYTES + MIB;
    let data = blob(total as usize);
    let n = num_blocks(total);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let src_a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&ledger_a));
    let src_b = ScriptedSource::new(data.clone())?
        .slow_to_start(Duration::from_secs(5))
        .paying(Arc::clone(&ledger_b));
    let root = src_a.root();
    let (store, dir) = fresh_store(root, total);
    let provider = StaticSources::new(vec![
        candidate(src_a.clone(), ledger_a, 0xA1, Some(cov(n, &[0]))),
        candidate(src_b.clone(), ledger_b, 0xB2, Some(cov(n, &[1]))),
    ])?;
    run_acquire(
        &store,
        &provider,
        root,
        total,
        &BudgetPacer::new(),
        &no_funding(),
        2,
        None,
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let last_block = 2 * DISCOVERY_BLOCK_BYTES;
    let took_last = src_a
        .timeline()
        .into_iter()
        .chain(src_b.timeline())
        .filter(|&(start, _, _)| start >= last_block)
        .map(|(_, opened, _)| opened)
        .min()
        .ok_or_else(|| anyhow::anyhow!("nobody opened the uncovered block"))?;
    let covered_done = src_b
        .timeline()
        .into_iter()
        .filter_map(|(start, _, finished)| (start < last_block).then_some(finished).flatten())
        .max()
        .ok_or_else(|| anyhow::anyhow!("B finished no covered leg"))?;
    assert!(
        took_last < covered_done,
        "the uncovered block started before the covered work ended"
    );
    Ok(())
}

// ---- the caller's size cap bounds every claim ----

/// Acquire `data`'s blob from one honest lane into a store sized by the
/// proven size `claim`, under `cap`. Returns the result, every progress
/// total, the store, and the bytes the source opened.
async fn acquire_capped(
    data: &[u8],
    claim: u64,
    cap: u64,
) -> anyhow::Result<(
    anyhow::Result<()>,
    Vec<u64>,
    ClientRangedStore,
    tempfile::TempDir,
    u64,
)> {
    let (sources, provider) = honest_lanes(data, &[0xA1])?;
    let root = sources.first().map_or_default(ScriptedSource::root);
    let (store, dir) = fresh_store(root, claim);
    let totals: Arc<Mutex<Vec<u64>>> = Arc::default();
    let seen = Arc::clone(&totals);
    let on_progress: Box<crate::ProgressCallback> = Box::new(move |_, total| {
        if let Ok(mut t) = seen.lock() {
            t.push(total);
        }
    });
    let result = run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            on_progress: Some(&on_progress),
            max_blob_bytes: cap,
            ..Knobs::lanes(1)
        },
    )
    .await;
    let totals = totals.lock().map_or_default(|t| t.clone());
    let opened = sources.first().map_or(0, ScriptedSource::opened_bytes);
    Ok((result, totals, store, dir, opened))
}

/// A blob within the cap completes, and no progress total passes the cap.
#[tokio::test(start_paused = true)]
async fn a_blob_within_the_cap_completes() -> anyhow::Result<()> {
    let data = blob(3 * MIB as usize);
    let cap = 5 * MIB;
    let (result, totals, store, dir, _) = acquire_capped(&data, 3 * MIB, cap).await?;
    result?;
    assert!(totals.iter().all(|&t| t <= cap), "{totals:?}");
    assert_eq!(store.proven(), Some(3 * MIB));
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok(())
}

/// A proven size past the cap ends the item with `BlobTooLarge` before any
/// leg opens.
#[tokio::test(start_paused = true)]
async fn a_blob_past_the_cap_ends_the_item() -> anyhow::Result<()> {
    let data = blob(3 * MIB as usize);
    let cap = 2 * MIB;
    let (result, totals, _store, _dir, opened) = acquire_capped(&data, 3 * MIB, cap).await?;
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a blob past the cap must fail"))?;
    assert!(
        err.downcast_ref::<crate::BlobTooLarge>().is_some(),
        "{err:#}"
    );
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Item));
    assert!(totals.iter().all(|&t| t <= cap), "{totals:?}");
    assert_eq!(opened, 0, "no leg opens");
    Ok(())
}

/// A blob exactly at the cap completes: the cap is a ceiling, not a
/// bound it must stay under.
#[tokio::test(start_paused = true)]
async fn a_blob_exactly_at_the_cap_completes() -> anyhow::Result<()> {
    let data = blob(2 * MIB as usize);
    let (result, _, store, _dir, _) = acquire_capped(&data, 2 * MIB, 2 * MIB).await?;
    result?;
    assert_eq!(store.proven(), Some(2 * MIB));
    Ok(())
}

/// A cap off the chunk-group grid: a proven size between the cap and the
/// end of its chunk group still ends the item with `BlobTooLarge`.
#[tokio::test(start_paused = true)]
async fn a_proven_size_past_an_unaligned_cap_ends_the_item() -> anyhow::Result<()> {
    let data = blob(2 * MIB as usize + 100);
    let cap = 2 * MIB + 50;
    let (result, _, store, _dir, _) = acquire_capped(&data, 2 * MIB + 100, cap).await?;
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a proven size past the cap must fail"))?;
    assert!(
        err.downcast_ref::<crate::BlobTooLarge>().is_some(),
        "{err:#}"
    );
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Item));
    assert_eq!(store.proven(), Some(2 * MIB + 100));
    Ok(())
}

/// Acquire `ranges` of `data`'s blob from one honest lane whose source
/// carries the same `cap`, into a store sized by the blob's own length.
async fn acquire_ranges_capped(
    data: &[u8],
    ranges: &[(u64, u64)],
    cap: u64,
) -> anyhow::Result<(anyhow::Result<()>, ClientRangedStore, ScriptedSource)> {
    let root = ScriptedSource::new(data.to_vec())?.root();
    let total = u64::try_from(data.len())?;
    let (store, dir) = fresh_store(root, total);
    std::mem::forget(dir);
    let (result, mut sources) = acquire_capped_into(&store, data, ranges, cap, 1).await?;
    let source = sources.pop().ok_or_else(|| anyhow::anyhow!("one source"))?;
    Ok((result, store, source))
}

/// Acquire `ranges` of `data`'s blob into `store` from `lanes` honest
/// sources, each carrying the same `cap`, with up to `lanes` lanes at once.
async fn acquire_capped_into(
    store: &ClientRangedStore,
    data: &[u8],
    ranges: &[(u64, u64)],
    cap: u64,
    lanes: u8,
) -> anyhow::Result<(anyhow::Result<()>, Vec<ScriptedSource>)> {
    let mut sources = Vec::new();
    let mut candidates = Vec::new();
    for provider in 0..lanes {
        let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
        let source = ScriptedSource::new(data.to_vec())?
            .paying(Arc::clone(&ledger))
            .capped(cap);
        candidates.push(candidate(
            source.clone(),
            ledger,
            0xA1_u8.saturating_add(provider),
            None,
        ));
        sources.push(source);
    }
    let root = store.root();
    let provider = StaticSources::new(candidates)?;
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    let result = acquire(
        AcquireTarget {
            store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(u64::try_from(data.len())?),
            ranges,
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: usize::from(lanes),
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: cap,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await;
    Ok((result, sources))
}

/// The cap bounds the bytes held for the blob, not the offsets read: a range
/// that lies wholly past the cap's offset is fetched while the bytes held
/// stay within the cap.
#[tokio::test(start_paused = true)]
async fn a_range_past_the_cap_offset_is_fetched_while_held_bytes_fit() -> anyhow::Result<()> {
    let data = blob(6 * MIB as usize);
    let cap = 2 * MIB;
    let (result, store, _source) = acquire_ranges_capped(&data, &[(4 * MIB, MIB)], cap).await?;
    result?;
    let held = ranges_content_len(&store.present_ranges().await?, store.total_bytes());
    assert_eq!(held, MIB);
    assert_eq!(
        store.read(4 * MIB, MIB).await?.as_ref(),
        data.get((4 * MIB) as usize..(5 * MIB) as usize)
            .unwrap_or_default()
    );
    Ok(())
}

/// Ranges that together hold more than the cap end the item with
/// `BlobTooLarge`, and the legs stop near the cap's worth of bytes.
#[tokio::test(start_paused = true)]
async fn ranges_over_the_cap_end_the_item() -> anyhow::Result<()> {
    let data = blob(6 * MIB as usize);
    let cap = 2 * MIB;
    let ranges = [(0, 3 * MIB / 2), (4 * MIB, 3 * MIB / 2)];
    let (result, store, source) = acquire_ranges_capped(&data, &ranges, cap).await?;
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("ranges over the cap must fail"))?;
    assert!(
        err.downcast_ref::<crate::BlobTooLarge>().is_some(),
        "{err:#}"
    );
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Item));
    let held = ranges_content_len(&store.present_ranges().await?, store.total_bytes());
    assert!(held <= cap, "the store holds at most the cap: {held}");
    assert!(
        source.opened_bytes() <= cap,
        "the legs open at most the cap: {}",
        source.opened_bytes()
    );
    Ok(())
}

/// Lanes share one cap: two lanes on two ranges that together hold more than
/// the cap open, between them, no more than the cap's worth. Each leg's room
/// is the room the store's held bytes leave, which a sibling lane's leg in
/// flight does not yet count in, so such a fetch runs one stream at a time.
#[tokio::test(start_paused = true)]
async fn ranges_over_the_cap_stay_within_it_across_lanes() -> anyhow::Result<()> {
    let data = blob(6 * MIB as usize);
    let cap = 2 * MIB;
    let ranges = [(0, 3 * MIB / 2), (4 * MIB, 3 * MIB / 2)];
    let root = ScriptedSource::new(data.clone())?.root();
    let (store, _dir) = fresh_store(root, 6 * MIB);
    let (result, sources) = acquire_capped_into(&store, &data, &ranges, cap, 2).await?;
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("ranges over the cap must fail"))?;
    assert!(
        err.downcast_ref::<crate::BlobTooLarge>().is_some(),
        "{err:#}"
    );
    let opened: u64 = sources.iter().map(ScriptedSource::opened_bytes).sum();
    assert!(opened <= cap, "the lanes open at most the cap: {opened}");
    let held = ranges_content_len(&store.present_ranges().await?, store.total_bytes());
    assert!(held <= cap, "the store holds at most the cap: {held}");
    Ok(())
}

/// Ranges whose bytes fit the cap keep every lane: two lanes split them, as
/// an uncapped fetch does.
#[tokio::test(start_paused = true)]
async fn ranges_within_the_cap_run_on_every_lane() -> anyhow::Result<()> {
    let data = blob(6 * MIB as usize);
    let cap = 2 * MIB;
    let ranges = [(0, MIB), (4 * MIB, MIB)];
    let root = ScriptedSource::new(data.clone())?.root();
    let (store, _dir) = fresh_store(root, 6 * MIB);
    let (result, sources) = acquire_capped_into(&store, &data, &ranges, cap, 2).await?;
    result?;
    assert!(
        sources.iter().all(|s| s.opened_bytes() > 0),
        "both lanes open a leg: {:?}",
        sources
            .iter()
            .map(ScriptedSource::opened_bytes)
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// A resumed store whose verified size needs more than the cap to complete
/// ends the item before it opens a leg: the size is proven, so nothing the
/// fetch could pull would fit.
#[tokio::test(start_paused = true)]
async fn a_proven_size_over_the_cap_ends_before_any_leg() -> anyhow::Result<()> {
    let data = blob(6 * MIB as usize);
    let root = ScriptedSource::new(data.clone())?.root();
    let (store, _dir) = fresh_store(root, 6 * MIB);
    // An uncapped earlier run pulls the last MiB, which proves the size.
    let (first, _) = acquire_capped_into(&store, &data, &[(5 * MIB, MIB)], 0, 1).await?;
    first?;
    assert_eq!(store.proven(), Some(6 * MIB));
    let cap = 2 * MIB;
    let (result, sources) = acquire_capped_into(&store, &data, &[(0, 0)], cap, 1).await?;
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a proven size over the cap must fail"))?;
    assert!(
        err.downcast_ref::<crate::BlobTooLarge>().is_some(),
        "{err:#}"
    );
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Item));
    let opened: u64 = sources.iter().map(ScriptedSource::opened_bytes).sum();
    assert_eq!(opened, 0, "no leg opens");
    Ok(())
}

// ---- a busy lane grows for a faulted lane's remainder (#2231) ----

/// Counts what a [`super::LaneWiden`] granted and got back.
#[derive(Default)]
struct WidenCount {
    granted: std::sync::atomic::AtomicUsize,
    released: std::sync::atomic::AtomicUsize,
    /// The most grants held at once.
    peak: std::sync::atomic::AtomicUsize,
    /// Each `grow` call's kind and whether it granted, in call order.
    calls: Mutex<Vec<(super::GrowFor, bool)>>,
}

impl WidenCount {
    fn granted(&self) -> usize {
        self.granted.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn released(&self) -> usize {
        self.released.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Each `grow` call's kind and whether it granted, in call order.
    fn calls(&self) -> Vec<(super::GrowFor, bool)> {
        self.calls.lock().map_or_default(|c| c.clone())
    }

    /// Count one `grow` call of `kind` that granted a stream or not.
    fn grew(&self, kind: super::GrowFor, granted: bool) {
        use std::sync::atomic::Ordering;
        self.granted
            .fetch_add(usize::from(granted), Ordering::SeqCst);
        let held = self.granted().saturating_sub(self.released());
        self.peak.fetch_max(held, Ordering::SeqCst);
        if let Ok(mut calls) = self.calls.lock() {
            calls.push((kind, granted));
        }
    }
}

/// A lane's widen hooks over `room` stream permits, like the CLI's permit
/// grant: `grow` hands out only what is free now, and `release` frees one.
fn counting_widen(room: usize) -> (super::LaneWiden, Arc<WidenCount>) {
    use std::sync::atomic::Ordering;
    let count = Arc::new(WidenCount::default());
    let (on_grow, on_release) = (Arc::clone(&count), Arc::clone(&count));
    let widen = super::LaneWiden::new(
        move |kind| {
            let held = on_grow.granted().saturating_sub(on_grow.released());
            let give = held < room;
            on_grow.grew(kind, give);
            give
        },
        move || {
            on_release.released.fetch_add(1, Ordering::SeqCst);
        },
    );
    (widen, count)
}

/// Static lanes that report every source fault the set records.
struct FaultLog<'a> {
    inner: &'a StaticSources<ScriptedSource>,
    faulted: Mutex<Vec<Address>>,
}

impl crate::SourceProvider for FaultLog<'_> {
    type Source = ScriptedSource;

    fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.inner.discover(hash)
    }

    fn connect<'b>(
        &'b self,
        holder: &'b crate::Holder,
        ended: &'b tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'b, StreamCandidate<ScriptedSource>> {
        self.inner.connect(holder, ended)
    }

    fn on_outcome(
        &self,
        holder: &crate::Holder,
        outcome: crate::source_set::LaneOutcome<'_>,
    ) -> crate::OutcomeAction {
        if let crate::source_set::LaneOutcome::Failed { verdict, .. } = outcome
            && verdict.cause.blames_source()
            && let Ok(mut f) = self.faulted.lock()
        {
            f.push(holder.provider);
        }
        crate::OutcomeAction::Keep
    }
}

/// Static lanes plus holders pushed after the start, each after its own
/// delay, and a count of discovery calls. Discovery returns `found`.
struct Arriving<'a> {
    inner: &'a StaticSources<ScriptedSource>,
    late: Mutex<Option<Vec<(Duration, crate::Holder)>>>,
    found: Vec<crate::Holder>,
    discovers: std::sync::atomic::AtomicUsize,
}

impl<'a> Arriving<'a> {
    fn new(
        inner: &'a StaticSources<ScriptedSource>,
        late: Vec<(Duration, crate::Holder)>,
        found: Vec<crate::Holder>,
    ) -> Self {
        Self {
            inner,
            late: Mutex::new(Some(late)),
            found,
            discovers: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn discovers(&self) -> usize {
        self.discovers.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl crate::SourceProvider for Arriving<'_> {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.discovers
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let found = self.found.clone();
        Box::pin(async move { Ok(found) })
    }

    fn connect<'b>(
        &'b self,
        holder: &'b crate::Holder,
        ended: &'b tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'b, StreamCandidate<ScriptedSource>> {
        self.inner.connect(holder, ended)
    }

    fn arrivals(&self) -> Option<crate::SourceStream<'_, crate::Holder>> {
        use futures_util::StreamExt as _;
        let late = self.late.lock().ok()?.take()?;
        Some(Box::pin(futures_util::stream::iter(late).then(
            |(after, holder)| async move {
                tokio::time::sleep(after).await;
                holder
            },
        )))
    }
}

/// `provider`'s static holder for the lane built with `byte`.
fn holder_of(provider: &StaticSources<ScriptedSource>, byte: u8) -> anyhow::Result<crate::Holder> {
    provider
        .holders()
        .into_iter()
        .find(|h| h.provider == Address::repeat_byte(byte))
        .ok_or_else(|| anyhow::anyhow!("no holder {byte:#x}"))
}

/// A holder pushed one second in takes a free lane beside a busy one, and
/// both lanes deliver.
#[tokio::test(start_paused = true)]
async fn a_late_holder_takes_a_free_lane() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = busy(&data, &la)?;
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a.clone(), la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
    ])?;
    let provider = Arriving::new(
        &lanes,
        vec![(Duration::from_secs(1), holder_of(&lanes, 0xB2)?)],
        Vec::new(),
    );
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, vec![holder_of(&lanes, 0xA1)?], root, 2).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(a.delivered_bytes() > 0);
    assert!(b.delivered_bytes() > 0, "the late holder delivered");
    Ok(())
}

/// Static lanes: discovery finds nothing new, and an origin round finds
/// `origins`.
struct OriginsBehind<'a> {
    inner: &'a StaticSources<ScriptedSource>,
    origins: Vec<crate::Holder>,
    asked: std::sync::atomic::AtomicUsize,
}

impl crate::SourceProvider for OriginsBehind<'_> {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn has_origins(&self) -> bool {
        true
    }

    fn discover_origins(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let found = self.origins.clone();
        Box::pin(async move { Ok(found) })
    }

    fn connect<'b>(
        &'b self,
        holder: &'b crate::Holder,
        ended: &'b tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'b, StreamCandidate<ScriptedSource>> {
        self.inner.connect(holder, ended)
    }
}

/// `holder` as an origin of last resort.
fn as_origin(holder: crate::Holder) -> crate::Holder {
    crate::Holder {
        role: crate::SourceRole::Origin,
        ..holder
    }
}

/// A download loses its only node midway. The origin finishes it, from the
/// bytes the node did not deliver.
#[tokio::test(start_paused = true)]
async fn an_origin_finishes_a_download_its_nodes_left() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let node = dead_after_first_mib(&data, &la)?;
    let origin = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (node.root(), node.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(node, la, 0xA1, None),
        candidate(origin.clone(), lb, 0xB2, None),
    ])?;
    let provider = OriginsBehind {
        inner: &lanes,
        origins: vec![as_origin(holder_of(&lanes, 0xB2)?)],
        asked: std::sync::atomic::AtomicUsize::new(0),
    };
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, vec![holder_of(&lanes, 0xA1)?], root, 4).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(provider.asked.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(
        (1..total).contains(&origin.delivered_bytes()),
        "the origin delivers only the rest: {}",
        origin.delivered_bytes()
    );
    Ok(())
}

/// A download loses its only holder midway, with a standby and an origin
/// known. The standby finishes it, and the nearer origin is paid nothing.
#[tokio::test(start_paused = true)]
async fn a_standby_finishes_a_download_before_an_origin() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let ledger = || Arc::new(PoolLedger::new(Cumulative::default()));
    let (la, lb, lc) = (ledger(), ledger(), ledger());
    let node = dead_after_first_mib(&data, &la)?;
    let stands_by = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let origin = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lc));
    let (root, total) = (node.root(), node.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(node, la, 0xA1, None),
        candidate(origin.clone(), lc, 0xC3, None),
        candidate(stands_by.clone(), lb, 0xB2, None),
    ])?;
    let provider = OriginsBehind {
        inner: &lanes,
        origins: Vec::new(),
        asked: std::sync::atomic::AtomicUsize::new(0),
    };
    let start = vec![
        holder_of(&lanes, 0xA1)?,
        as_origin(holder_of(&lanes, 0xC3)?),
        crate::Holder {
            role: crate::SourceRole::Standby,
            ..holder_of(&lanes, 0xB2)?
        },
    ];
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, start, root, 4).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(stands_by.delivered_bytes() > 0, "the standby delivered");
    assert_eq!(origin.delivered_bytes(), 0, "the origin stays out");
    assert_eq!(provider.asked.load(std::sync::atomic::Ordering::SeqCst), 0);
    Ok(())
}

/// A node joins while an origin serves the whole blob. The origin's lane does
/// not use up the one lane the fetch may run, and the node takes over work.
#[tokio::test(start_paused = true)]
async fn a_node_that_returns_takes_work_from_an_origin() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let origin = busy(&data, &la)?;
    let node = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (origin.root(), origin.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(origin, la, 0xA1, None),
        candidate(node.clone(), lb, 0xB2, None),
    ])?;
    let provider = Arriving::new(
        &lanes,
        vec![(Duration::from_secs(1), holder_of(&lanes, 0xB2)?)],
        Vec::new(),
    );
    let (store, dir) = fresh_store(root, total);
    let start = vec![as_origin(holder_of(&lanes, 0xA1)?)];
    acquire_over(&store, &provider, start, root, 1).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(node.delivered_bytes() > 0, "the node delivered");
    Ok(())
}

/// A node joins while an origin serves. From then on the origin finishes the
/// range it has and opens no other one while the node works. When the node
/// dies, the origin works again.
#[tokio::test(start_paused = true)]
async fn an_origin_opens_no_range_while_a_node_works() -> anyhow::Result<()> {
    for node_dies in [false, true] {
        let data = blob(64 * MIB as usize);
        let ledger = || Arc::new(PoolLedger::new(Cumulative::default()));
        let (la, lb) = (ledger(), ledger());
        let origin = busy(&data, &la)?;
        let node = if node_dies {
            dead_after_first_mib(&data, &lb)?
        } else {
            busy(&data, &lb)?
        };
        let (root, total) = (origin.root(), origin.total_bytes());
        let lanes = StaticSources::new(vec![
            candidate(origin.clone(), la, 0xA1, None),
            candidate(node.clone(), lb, 0xB2, None),
        ])?;
        let provider = Arriving::new(
            &lanes,
            vec![(Duration::from_secs(1), holder_of(&lanes, 0xB2)?)],
            Vec::new(),
        );
        let (store, dir) = fresh_store(root, total);
        let start = vec![as_origin(holder_of(&lanes, 0xA1)?)];
        acquire_over(&store, &provider, start, root, 2).await?;
        store.finalize().await?;
        assert_eq!(std::fs::read(dir.path().join("b"))?, data);
        assert!(node.delivered_bytes() > 0, "the node delivered");
        let opened = origin.opened_ranges();
        if node_dies {
            assert!(opened.len() > 1, "the origin takes the rest: {opened:?}");
        } else {
            assert_eq!(opened, vec![(0, total)]);
        }
    }
    Ok(())
}

/// A download whose node refuses the pool's funds asks the origins before the
/// funding step, which sends a transaction. An origin that serves saves the
/// step.
#[tokio::test(start_paused = true)]
async fn a_download_asks_the_origins_before_a_funding_step() -> anyhow::Result<()> {
    let unfunded = || {
        anyhow::Error::new(crate::UpstreamRefused::mid_stream(
            decdn_protocol::client::StreamError::Unfunded,
        ))
    };
    let data = blob(2 * MIB as usize);
    for origin_serves in [true, false] {
        let ledger = || Arc::new(PoolLedger::new(Cumulative::default()));
        let (la, lb) = (ledger(), ledger());
        let node = ScriptedSource::new(data.clone())?
            .refusing_opens_from(0, unfunded)
            .paying(Arc::clone(&la));
        let origin = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
        let origin = if origin_serves {
            origin
        } else {
            origin.refusing_opens_from(0, unfunded)
        };
        let (root, total) = (node.root(), node.total_bytes());
        let lanes = StaticSources::new(vec![
            candidate(node, la, 0xA1, None),
            candidate(origin.clone(), lb, 0xB2, None),
        ])?;
        let provider = OriginsBehind {
            inner: &lanes,
            origins: vec![as_origin(holder_of(&lanes, 0xB2)?)],
            asked: std::sync::atomic::AtomicUsize::new(0),
        };
        let (store, _dir) = fresh_store(root, total);
        let funder = FakeFunder::new(Recovery::Unavailable);
        let holders = vec![holder_of(&lanes, 0xA1)?];
        let gate = recovery_gate();
        let ended = acquire_among(&store, &provider, holders, root, &funder, &gate).await;
        assert_eq!(ended.is_ok(), origin_serves, "{ended:?}");
        assert!(provider.asked.load(std::sync::atomic::Ordering::SeqCst) > 0);
        assert_eq!(funder.calls().len(), usize::from(!origin_serves));
    }
    Ok(())
}

/// While a node's lane runs, an origin's lane takes no queued range and no
/// steal, and what only it covers counts as uncovered, so the node takes it.
/// Beside a node barred from pull-through, the origin works as any lane.
#[test]
fn an_origin_lane_stands_aside_for_a_node() -> anyhow::Result<()> {
    use decdn_bao_range::align_range;

    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let queued = align_range(DISCOVERY_BLOCK_BYTES, 0, total)?;
    let mut work = super::Work::new([queued.clone()].into(), [0; 32], false);
    let origin = work.add_lane(None, total);
    let node = work.add_lane(Some(cov(2, &[0])), total);
    work.set_last_resort(origin, true);
    let whole = cov(2, &[0, 1]);
    let all = [(0, total)];

    assert!(work.pick(origin, total, &whole, true, &all)?.is_none());
    assert!(!work.steal_due(origin, total, &whole, &all)?);
    assert!(work.uncovered(total));
    let picked = work.pick(node, total, &cov(2, &[0]), true, &all)?;
    assert!(picked.is_some_and(|p| p.uncovered));

    // The node ends, so the origin works again.
    work.clear(node)?;
    work.pending.push_back(queued.clone());
    work.park(node);
    assert!(work.pick(origin, total, &whole, true, &all)?.is_some());

    // A node that may serve only its own blocks cannot take the queue.
    work.clear(origin)?;
    work.pending.push_back(queued);
    work.revive(node);
    work.set_no_uncovered(node, true);
    assert!(work.pick(origin, total, &whole, true, &all)?.is_some());
    Ok(())
}

/// #2303: a holder of only the last block arrives while the full holder
/// streams the whole blob as one range. It steals from inside its block,
/// and the stolen part is fetched once.
#[tokio::test(start_paused = true)]
async fn a_late_tail_holder_steals_the_covered_tail_and_fetches_each_byte_once()
-> anyhow::Result<()> {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let data = blob(2 * B as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = busy(&data, &la)?;
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a.clone(), la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, Some(cov(2, &[1]))),
    ])?;
    let provider = Arriving::new(
        &lanes,
        vec![(Duration::from_secs(1), holder_of(&lanes, 0xB2)?)],
        Vec::new(),
    );
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, vec![holder_of(&lanes, 0xA1)?], root, 2).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(
        a.opened_ranges().first().copied(),
        Some((0, total)),
        "the full holder starts on the whole blob, so the tail holder can only steal"
    );
    assert!(b.delivered_bytes() > 0, "the tail holder stole its block");
    assert!(
        b.opened_ranges().iter().all(|&(s, _)| s >= B),
        "the tail holder opens only inside its block: {:?}",
        b.opened_ranges()
    );
    assert!(
        a.delivered_bytes() + b.delivered_bytes() <= total + decdn_bao_range::CHUNK_GROUP_BYTES,
        "each byte is fetched once: a {} + b {} for {total}",
        a.delivered_bytes(),
        b.delivered_bytes()
    );
    Ok(())
}

/// The only starting holder refuses every stream. With a holder still to
/// arrive, the loop asks for no discovery and completes from the arrival.
#[tokio::test(start_paused = true)]
async fn a_late_holder_rescues_a_faulted_start() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, || anyhow::anyhow!("scripted refusal"))
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b, lb, 0xB2, None),
    ])?;
    let provider = Arriving::new(
        &lanes,
        vec![(Duration::from_secs(2), holder_of(&lanes, 0xB2)?)],
        Vec::new(),
    );
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, vec![holder_of(&lanes, 0xA1)?], root, 1).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(
        provider.discovers(),
        0,
        "no discovery while arrivals are open"
    );
    Ok(())
}

/// A rejection of this client's voucher that no heal takes: its node declines
/// the fetch.
fn declines() -> anyhow::Error {
    anyhow::Error::new(crate::UpstreamVoucherRejected {
        reason: decdn_protocol::client::VoucherRejectReason::BadSignature,
        bundle: None,
    })
}

/// The only known holder declines while another node's answer is still on its
/// way: the fetch waits for that answer and completes from it.
#[tokio::test(start_paused = true)]
async fn a_late_holder_serves_after_the_only_holder_declines() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, declines)
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b, lb, 0xB2, None),
    ])?;
    let provider = Arriving::new(
        &lanes,
        vec![(Duration::from_secs(2), holder_of(&lanes, 0xB2)?)],
        Vec::new(),
    );
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, vec![holder_of(&lanes, 0xA1)?], root, 1).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(provider.discovers(), 0, "the late answer was enough");
    Ok(())
}

/// Every known holder declined and the last pending answer brings no other:
/// the fetch ends once the answers have all come in, with no discovery.
#[tokio::test(start_paused = true)]
async fn a_declined_fetch_ends_once_the_answers_are_in() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, declines)
        .paying(Arc::clone(&la));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![candidate(a, la, 0xA1, None)])?;
    let sole = holder_of(&lanes, 0xA1)?;
    let provider = Arriving::new(
        &lanes,
        vec![(Duration::from_secs(3), sole.clone())],
        Vec::new(),
    );
    let (store, _dir) = fresh_store(root, total);
    let started = tokio::time::Instant::now();
    let err = acquire_over(&store, &provider, vec![sole], root, 1)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("no node serves"))?;
    assert!(
        err.downcast_ref::<crate::NoNodeWillServe>().is_some(),
        "{err:#}"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    assert_eq!(provider.discovers(), 0);
    Ok(())
}

/// The only holder raises its price above the limit: the running fetch looks
/// for another source, finds none, and ends with the price.
#[tokio::test(start_paused = true)]
async fn a_price_raised_above_the_limit_ends_the_fetch() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data)?
        .refusing_opens_from(0, || {
            anyhow::Error::new(crate::RateAboveCeiling::above_limit(21, 20))
        })
        .paying(Arc::clone(&la));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![candidate(a, Arc::clone(&la), 0xA1, None)])?;
    let sole = holder_of(&lanes, 0xA1)?;
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    let (store, _dir) = fresh_store(root, total);
    let fetch = acquire_over(&store, &provider, vec![sole], root, 1);
    let err = tokio::time::timeout(Duration::from_mins(1), fetch)
        .await?
        .err()
        .ok_or_else(|| anyhow::anyhow!("no node serves"))?;
    let price = err.downcast_ref::<crate::PriceAboveLimit>();
    assert_eq!(price.map(|p| (p.lowest_quote, p.limit)), Some((21, 20)));
    assert_eq!(provider.discovers(), 1, "one fresh look");
    assert_eq!(la.committed().bytes, U256::ZERO, "nothing was paid");
    Ok(())
}

/// The only holder serves a part of the blob, then asks for more than the limit
/// on its next stream. The fetch ends with the price, and the store keeps the
/// verified part for a fetch under a higher limit.
#[tokio::test(start_paused = true)]
async fn a_price_raised_mid_fetch_keeps_the_verified_bytes() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data)?
        .with_fault_after(MIB as usize, || anyhow::anyhow!("scripted reset"))
        .refusing_opens_from(1, || {
            anyhow::Error::new(crate::RateAboveCeiling::above_limit(21, 20))
        })
        .paying(Arc::clone(&la));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![candidate(a, Arc::clone(&la), 0xA1, None)])?;
    let sole = holder_of(&lanes, 0xA1)?;
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    let (store, _dir) = fresh_store(root, total);
    let fetch = acquire_over(&store, &provider, vec![sole], root, 1);
    let err = tokio::time::timeout(Duration::from_mins(5), fetch)
        .await?
        .err()
        .ok_or_else(|| anyhow::anyhow!("no node serves"))?;
    let price = err.downcast_ref::<crate::PriceAboveLimit>();
    assert_eq!(price.map(|p| (p.lowest_quote, p.limit)), Some((21, 20)));
    let gaps = crate::driver::contiguous_byte_ranges(&store.missing_ranges(0, total).await?, total);
    let missing: u64 = gaps.iter().map(|&(_, len)| len).sum();
    assert!(
        (1..=total - MIB / 2).contains(&missing),
        "{missing} bytes of {total} are missing"
    );
    Ok(())
}

/// [`holder_of`], as the nearest source, standing by.
fn standby_of(provider: &StaticSources<ScriptedSource>, byte: u8) -> anyhow::Result<crate::Holder> {
    Ok(crate::Holder {
        rank: -1.0,
        discovered_holder: false,
        role: crate::SourceRole::Standby,
        ..holder_of(provider, byte)?
    })
}

/// The only holder declines: one standby serves the whole blob and is paid
/// for it, a second standby stays unasked, and no discovery runs.
#[tokio::test(start_paused = true)]
async fn one_standby_serves_after_the_only_holder_declines() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let ledgers = [(); 3].map(|()| Arc::new(PoolLedger::new(Cumulative::default())));
    let [la, lb, lc] = ledgers;
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, declines)
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let c = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lc));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b.clone(), Arc::clone(&lb), 0xB2, None),
        candidate(c.clone(), lc, 0xC3, None),
    ])?;
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    let holders = vec![
        holder_of(&lanes, 0xA1)?,
        standby_of(&lanes, 0xB2)?,
        crate::Holder {
            rank: 0.0,
            ..standby_of(&lanes, 0xC3)?
        },
    ];
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, holders, root, 4).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(provider.discovers(), 0, "the standby was at hand");
    assert!(c.opened_ranges().is_empty(), "one standby at a time");
    assert_eq!(b.opened_ranges(), vec![(0, total)], "on one stream");
    assert!(
        lb.committed().bytes >= U256::from(total),
        "the standby is paid"
    );
    Ok(())
}

/// A standby that answers late serves at once, while other answers are still
/// pending.
#[tokio::test(start_paused = true)]
async fn a_late_standby_serves_after_the_only_holder_declines() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, declines)
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b, lb, 0xB2, None),
    ])?;
    let late = vec![
        (Duration::from_secs(2), standby_of(&lanes, 0xB2)?),
        (Duration::from_mins(1), holder_of(&lanes, 0xA1)?),
    ];
    let provider = Arriving::new(&lanes, late, Vec::new());
    let (store, dir) = fresh_store(root, total);
    let started = tokio::time::Instant::now();
    acquire_over(&store, &provider, vec![holder_of(&lanes, 0xA1)?], root, 1).await?;
    assert!(started.elapsed() < Duration::from_secs(10));
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok(())
}

/// A fetch its holders serve never opens a standby, however near it is and
/// however many lanes are free. A holder whose first lane build fails is
/// waited for.
#[tokio::test(start_paused = true)]
async fn a_healthy_fetch_never_starts_a_standby() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let ledgers = [(); 3].map(|()| Arc::new(PoolLedger::new(Cumulative::default())));
    let [la, lb, lc] = ledgers;
    let a = busy(&data, &la)?;
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let c = busy(&data, &lc)?;
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
        candidate(c, lc, 0xC3, None),
    ])?;
    let both = vec![
        holder_of(&lanes, 0xA1)?,
        standby_of(&lanes, 0xB2)?,
        holder_of(&lanes, 0xC3)?,
    ];
    let (store, _dir) = fresh_store(root, total);
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    acquire_over(&store, &provider, both, root, 4).await?;
    assert!(b.opened_ranges().is_empty(), "two holders serve");

    let ld = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let flaky = FlakyBuild {
        lanes: StaticSources::new(vec![
            candidate(busy(&data, &ld)?, ld, 0xA1, None),
            candidate(b.clone(), lb, 0xB2, None),
        ])?,
        flaky: Address::repeat_byte(0xA1),
        failed: std::sync::atomic::AtomicBool::new(false),
    };
    let sole = vec![
        holder_of(&flaky.lanes, 0xA1)?,
        standby_of(&flaky.lanes, 0xB2)?,
    ];
    let (store, _dir) = fresh_store(root, total);
    acquire_over(&store, &flaky, sole, root, 4).await?;
    assert!(
        b.opened_ranges().is_empty(),
        "the holder's build is waited for"
    );
    Ok(())
}

/// Static lanes, the first build of `flaky`'s failing.
struct FlakyBuild {
    lanes: StaticSources<ScriptedSource>,
    flaky: Address,
    failed: std::sync::atomic::AtomicBool,
}

impl crate::SourceProvider for FlakyBuild {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        if holder.provider == self.flaky
            && !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return Box::pin(async { anyhow::bail!("no free stream") });
        }
        self.lanes.connect(holder, ended)
    }
}

/// The only holder stops partway and cools: a standby takes the rest at once,
/// and no verified byte is fetched twice.
#[tokio::test(start_paused = true)]
async fn a_standby_takes_the_rest_while_the_only_holder_cools() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = dead_after_first_mib(&data, &la)?;
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
    ])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let (store, dir) = fresh_store(root, total);
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    let started = tokio::time::Instant::now();
    acquire_over(&store, &provider, holders, root, 1).await?;
    assert!(
        started.elapsed() < crate::health::COOL_BASE,
        "the standby did not wait for the holder"
    );
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    let opens = b.opened_ranges();
    assert!(
        !opens.is_empty() && opens.iter().all(|&(offset, _)| offset > 0),
        "the standby continues past the holder's bytes: {opens:?}"
    );
    Ok(())
}

/// A partial holder serves its block and declines the other: a standby takes
/// the block the holder may not take, and only that one.
#[tokio::test(start_paused = true)]
async fn a_standby_takes_what_a_partial_holder_does_not_cover() -> anyhow::Result<()> {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .refusing_blocks(&[1], || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Declined))
        });
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let root = a.root();
    let lanes = StaticSources::new(vec![
        candidate(a.clone(), la, 0xA1, Some(cov(2, &[0]))),
        candidate(b.clone(), lb, 0xB2, None),
    ])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let (store, dir) = fresh_store(root, total);
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    acquire_over(&store, &provider, holders, root, 2).await?;
    store.finalize().await?;
    assert!(std::fs::read(dir.path().join("b"))? == data);
    let opens = b.opened_ranges();
    assert!(
        !opens.is_empty() && opens.iter().all(|&(at, _)| at >= DISCOVERY_BLOCK_BYTES),
        "the standby serves the uncovered block alone: {opens:?}"
    );
    Ok(())
}

/// A holder that refuses the pool's funding is topped up, and asked again
/// until the nodes see the deposit, before a standby is.
#[tokio::test(start_paused = true)]
async fn a_top_up_and_its_settling_come_before_a_standby() -> anyhow::Result<()> {
    let data = blob(MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?
        .paying(Arc::clone(&la))
        .fault_times_after(3, 0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
        });
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
    ])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let (store, dir) = fresh_store(root, total);
    // The deposit the context already holds: nothing rises.
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::from(u128::MAX)));
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    acquire_among(
        &store,
        &provider,
        holders,
        root,
        &funder,
        &RecoveryGate::new(),
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(funder.calls().len(), 1, "one funding step");
    assert!(b.opened_ranges().is_empty(), "the holder serves");
    Ok(())
}

/// Arrivals that end with nothing hand the loop back to discovery.
#[tokio::test(start_paused = true)]
async fn discovery_resumes_once_arrivals_end() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, || anyhow::anyhow!("scripted refusal"))
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b, lb, 0xB2, None),
    ])?;
    let provider = Arriving::new(&lanes, Vec::new(), vec![holder_of(&lanes, 0xB2)?]);
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, vec![holder_of(&lanes, 0xA1)?], root, 1).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        provider.discovers() >= 1,
        "discovery ran once arrivals ended"
    );
    Ok(())
}

/// Static lanes whose builds each take `build` to finish, with no arrivals,
/// a count of discovery calls and the time of the first. Discovery returns
/// the static holders.
struct SlowBuilds<'a> {
    inner: &'a StaticSources<ScriptedSource>,
    build: Duration,
    discovers: std::sync::atomic::AtomicUsize,
    created: tokio::time::Instant,
    first_discover: Mutex<Option<tokio::time::Instant>>,
}

impl<'a> SlowBuilds<'a> {
    fn new(inner: &'a StaticSources<ScriptedSource>, build: Duration) -> Self {
        Self {
            inner,
            build,
            discovers: std::sync::atomic::AtomicUsize::new(0),
            created: tokio::time::Instant::now(),
            first_discover: Mutex::new(None),
        }
    }

    fn discovers(&self) -> usize {
        self.discovers.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How long after the provider was made the first discovery ran.
    fn first_discover_after(&self) -> Option<Duration> {
        let first = *self
            .first_discover
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        first.map(|at| at.duration_since(self.created))
    }
}

impl crate::SourceProvider for SlowBuilds<'_> {
    type Source = ScriptedSource;

    fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.discovers
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.first_discover
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(tokio::time::Instant::now);
        self.inner.discover(hash)
    }

    fn connect<'b>(
        &'b self,
        holder: &'b crate::Holder,
        ended: &'b tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'b, StreamCandidate<ScriptedSource>> {
        let lane = self.inner.connect(holder, ended);
        let delay = self.build;
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            lane.await
        })
    }
}

/// A store-routed start: every holder holds the whole blob, no discovery round
/// is pending, and every lane is still building on the first pass. The
/// building lanes cover every missing range, so the fetch asks for no
/// discovery (#2677).
#[tokio::test(start_paused = true)]
async fn full_holders_still_building_ask_for_no_discovery() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let (la, lb, lc) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let c = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lc));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b, lb, 0xB2, None),
        candidate(c, lc, 0xC3, None),
    ])?;
    let provider = SlowBuilds::new(&lanes, Duration::from_millis(200));
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, lanes.holders(), root, 3).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(
        provider.discovers(),
        0,
        "building lanes over the whole blob leave no range uncovered"
    );
    Ok(())
}

/// The only holder covers block 0 of a two-block blob, and its lane is still
/// building on the first pass. No known holder covers block 1, so the fetch
/// asks for a discovery before the lane is built.
#[tokio::test(start_paused = true)]
async fn a_range_no_building_lane_covers_asks_for_discovery() -> anyhow::Result<()> {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let data = blob(2 * B as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&la));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![candidate(a, la, 0xA1, Some(cov(2, &[0])))])?;
    let build = Duration::from_millis(200);
    let provider = SlowBuilds::new(&lanes, build);
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, lanes.holders(), root, 1).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        provider
            .first_discover_after()
            .is_some_and(|after| after < build),
        "block 1 has no known holder, so discovery looks for one while the lane builds: \
         first discovery {:?} after the start",
        provider.first_discover_after()
    );
    Ok(())
}

/// Acquire the whole blob into `store` over `provider`'s lanes, with the
/// lane watchdog on.
async fn acquire_over<P: crate::SourceProvider>(
    store: &ClientRangedStore,
    provider: &P,
    holders: Vec<crate::Holder>,
    root: [u8; 32],
    lanes: usize,
) -> anyhow::Result<()> {
    let total = store.total_bytes();
    let mut set = SourceSet::new(provider, root, Arc::default(), holders);
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let whole = [(0, total)];
    acquire(
        AcquireTarget {
            store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &whole,
        },
        &mut set,
        &AcquireEnv {
            pacer: &pacer,
            funder: &funder,
            recovery: &gate,
            credentials: None,
            max_lanes: lanes,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await
}

/// A lane that dies after its first MiB and refuses every later stream.
fn dead_after_first_mib(data: &[u8], ledger: &Arc<PoolLedger>) -> anyhow::Result<ScriptedSource> {
    Ok(ScriptedSource::new(data.to_vec())?
        .with_fault_after(MIB as usize, || anyhow::anyhow!("scripted reset"))
        .refusing_opens_from(1, || anyhow::anyhow!("scripted refusal"))
        .paying(Arc::clone(ledger)))
}

/// A lane busy with a long range: every leg pauses 5 s after its first MiB.
fn busy(data: &[u8], ledger: &Arc<PoolLedger>) -> anyhow::Result<ScriptedSource> {
    Ok(ScriptedSource::new(data.to_vec())?
        .stall_after(MIB, Duration::from_secs(5))
        .paying(Arc::clone(ledger)))
}

/// Three lanes, no reserve: one node dies mid-range while the other two
/// are busy with long ranges. A busy lane that covers the dead node's
/// remainder takes it on one extra stream, so the remainder starts before
/// either busy lane finishes its own range, and the grant comes back.
#[tokio::test(start_paused = true)]
async fn a_dead_nodes_remainder_is_taken_by_a_busy_covering_lane() -> anyhow::Result<()> {
    let data = blob(48 * MIB as usize);
    let ledgers: Vec<Arc<PoolLedger>> = (0..3)
        .map(|_| Arc::new(PoolLedger::new(Cumulative::default())))
        .collect();
    let [la, lb, lc] = ledgers.as_slice() else {
        anyhow::bail!("three ledgers");
    };
    let a = dead_after_first_mib(&data, la)?;
    let b = busy(&data, lb)?;
    let c = busy(&data, lc)?;
    let (widen_b, count_b) = counting_widen(1);
    let (widen_c, count_c) = counting_widen(1);
    let mut cand_b = candidate(b.clone(), Arc::clone(lb), 0xB2, None);
    cand_b.widen = Some(widen_b);
    let mut cand_c = candidate(c.clone(), Arc::clone(lc), 0xC3, None);
    cand_c.widen = Some(widen_c);
    let provider = StaticSources::new(vec![
        candidate(a.clone(), Arc::clone(la), 0xA1, None),
        cand_b,
        cand_c,
    ])?;
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, provider.holders(), root, 3).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let (dead_start, _, _) = a
        .timeline()
        .first()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("A opened its range"))?;
    let dead_end = dead_start + total / 3;
    let remainder_opened = b
        .timeline()
        .into_iter()
        .chain(c.timeline())
        .filter(|&(start, _, _)| start > dead_start && start < dead_end)
        .map(|(_, opened, _)| opened)
        .min()
        .ok_or_else(|| anyhow::anyhow!("a busy lane took the remainder"))?;
    let first_finish = |src: &ScriptedSource| {
        src.timeline()
            .first()
            .and_then(|&(_, _, finished)| finished)
    };
    let busy_done = first_finish(&b)
        .into_iter()
        .chain(first_finish(&c))
        .min()
        .ok_or_else(|| anyhow::anyhow!("the busy lanes finished their ranges"))?;
    assert!(
        remainder_opened < busy_done,
        "the remainder started before either busy lane finished its own range"
    );
    let granted = count_b.granted() + count_c.granted();
    assert!(granted >= 1, "a busy lane grew one extra stream");
    assert_eq!(
        count_b.released() + count_c.released(),
        granted,
        "every extra stream gave its grant back"
    );
    Ok(())
}

/// A node that refuses the extra stream is not cooled for it: the refusal
/// stops only that stream, the lane's own worker takes the range once its
/// own range ends, the fetch completes, and the grant comes back.
#[tokio::test(start_paused = true)]
async fn a_fault_on_an_extra_stream_does_not_cool_the_node() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    // B's second open is the extra stream: it refuses it.
    let b = busy(&data, &lb)?.refusing_open(1, || anyhow::anyhow!("scripted overload"));
    let (widen, count) = counting_widen(1);
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, None);
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None), cand_b])?;
    let provider = FaultLog {
        inner: &lanes,
        faulted: Mutex::new(Vec::new()),
    };
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, lanes.holders(), root, 2).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    // A returns after its cooldown, faults again, and B may be asked again
    // once its first extra stream has ended: at most one at a time.
    assert!(count.granted() >= 1, "B grew an extra stream");
    assert_eq!(
        count.released(),
        count.granted(),
        "every grant came back, the refused one included"
    );
    let faulted = provider.faulted.lock().map_or_default(|f| f.clone());
    assert!(
        !faulted.contains(&Address::repeat_byte(0xB2)),
        "the refused extra stream must not cool B: {faulted:?}"
    );
    assert!(
        faulted.contains(&Address::repeat_byte(0xA1)),
        "A's death is A's"
    );
    Ok(())
}

/// Open `gate` once `ready` holds, checking each virtual millisecond.
async fn open_when(ready: impl Fn() -> bool, gate: &tokio::sync::watch::Sender<bool>) {
    while !ready() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    gate.send_replace(true);
}

/// How many times `provider` recorded a fault for the node `byte` names.
fn faults_of(provider: &FaultLog<'_>, byte: u8) -> usize {
    provider.faulted.lock().map_or_default(|f| {
        f.iter()
            .filter(|&&p| p == Address::repeat_byte(byte))
            .count()
    })
}

/// Acquire over `provider` while `release` opens the scenario's gates in
/// order. A gate that never opens ends the test with an error.
async fn acquire_gated(
    store: &ClientRangedStore,
    provider: &FaultLog<'_>,
    root: [u8; 32],
    release: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    let fetch = acquire_over(store, provider, provider.inner.holders(), root, 2);
    let (fetched, ()) = tokio::time::timeout(
        Duration::from_mins(5),
        futures_util::future::join(fetch, release),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch ended or stalled before a gate opened"))?;
    fetched
}

/// A lane's last live worker faults for the lane (#2231): when the lane's
/// own worker has faulted and stopped, a fault on its extra stream cools
/// the node too.
#[tokio::test(start_paused = true)]
async fn an_extra_stream_that_outlives_its_lane_faults_for_the_lane() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    // B's first two readers (its own range, then the extra stream opened
    // for A's remainder) fault after 4 MiB. The own leg's fault waits
    // until the extra stream has opened, and the extra's fault waits
    // until the own worker's fault is recorded, so the extra faults with
    // no own worker left.
    let (own_gate, own_held) = tokio::sync::watch::channel(false);
    let (extra_gate, extra_held) = tokio::sync::watch::channel(false);
    let b = ScriptedSource::new(data.clone())?
        .fault_times_after(2, 4 * MIB as usize, || anyhow::anyhow!("scripted reset"))
        .holding_fault(0, own_held)
        .holding_fault(1, extra_held)
        .paying(Arc::clone(&lb));
    let (widen, count) = counting_widen(1);
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, None);
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None), cand_b])?;
    let provider = FaultLog {
        inner: &lanes,
        faulted: Mutex::new(Vec::new()),
    };
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let release = async {
        open_when(|| b.opened_ranges().len() >= 2, &own_gate).await;
        open_when(|| faults_of(&provider, 0xB2) >= 1, &extra_gate).await;
    };
    acquire_gated(&store, &provider, root, release).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    assert!(count.granted() >= 1, "B grew an extra stream");
    assert_eq!(count.released(), count.granted());
    assert_eq!(
        faults_of(&provider, 0xB2),
        2,
        "the own worker's fault and the last live worker's fault both cool B"
    );
    Ok(())
}

/// A node is charged once per outage: after its lane's own worker faulted
/// and was charged, its extra stream refused with no verified byte in
/// between does not charge it again.
#[tokio::test(start_paused = true)]
async fn an_outage_charges_the_node_once() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    // B's own leg faults after 4 MiB, once the extra stream for A's
    // remainder has opened. The extra is refused only once the own
    // worker's fault is recorded, with no byte in between.
    let (own_gate, own_held) = tokio::sync::watch::channel(false);
    let (extra_gate, extra_held) = tokio::sync::watch::channel(false);
    let b = ScriptedSource::new(data.clone())?
        .fault_once_after(4 * MIB as usize, || anyhow::anyhow!("scripted reset"))
        .refusing_open(1, || anyhow::anyhow!("scripted overload"))
        .holding_fault(0, own_held)
        .holding_fault(1, extra_held)
        .paying(Arc::clone(&lb));
    let (widen, count) = counting_widen(1);
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, None);
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None), cand_b])?;
    let provider = FaultLog {
        inner: &lanes,
        faulted: Mutex::new(Vec::new()),
    };
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let release = async {
        open_when(|| b.opened_ranges().len() >= 2, &own_gate).await;
        open_when(|| faults_of(&provider, 0xB2) >= 1, &extra_gate).await;
    };
    acquire_gated(&store, &provider, root, release).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    assert!(count.granted() >= 1, "B grew an extra stream");
    assert_eq!(count.released(), count.granted());
    assert_eq!(faults_of(&provider, 0xB2), 1, "one outage, one charge");
    Ok(())
}

// ---- growth retries, and a lane's lease ends with its worker (#2230) ----

/// A lane's widen hooks over `free`, stream permits it shares with
/// sibling fetches the test plays: `grow` takes only permits free now,
/// and `release` puts one back. An extra stream leaves `keep` permits
/// free, as the CLI keeps one back for a sibling's first stream; a
/// restart may take the last one.
fn shared_widen(
    free: &Arc<std::sync::atomic::AtomicUsize>,
    keep: usize,
) -> (super::LaneWiden, Arc<WidenCount>) {
    use std::sync::atomic::Ordering;
    let count = Arc::new(WidenCount::default());
    let (on_grow, on_release) = (Arc::clone(&count), Arc::clone(&count));
    let (take, give) = (Arc::clone(free), Arc::clone(free));
    let widen = super::LaneWiden::new(
        move |kind| {
            let keep = match kind {
                super::GrowFor::Restart => 0,
                super::GrowFor::Extra => keep,
            };
            let taken = take
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                    (n > keep).then(|| n.saturating_sub(1))
                })
                .is_ok();
            on_grow.grew(kind, taken);
            taken
        },
        move || {
            give.fetch_add(1, Ordering::SeqCst);
            on_release.released.fetch_add(1, Ordering::SeqCst);
        },
    );
    (widen, count)
}

/// When a node dies, the busy lane has no free stream, and a sibling
/// fetch frees one later, the loop asks for growth again on its retry
/// clock: the remainder starts on an extra stream long before the busy
/// lane's own range ends, and before the dead node comes back from its
/// cooldown to fault again, if it does.
#[tokio::test(start_paused = true)]
async fn growth_is_asked_again_once_a_stream_frees() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let data = blob(32 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    let b = busy(&data, &lb)?;
    let free = Arc::new(AtomicUsize::new(0));
    let (widen, count) = shared_widen(&free, 0);
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, None);
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None), cand_b])?;
    let provider = FaultLog {
        inner: &lanes,
        faulted: Mutex::new(Vec::new()),
    };
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    // A sibling fetch gives its permit back a while after A's fault, when
    // the growth request A's fault made has already found none.
    let release = async {
        while faults_of(&provider, 0xA1) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        free.fetch_add(1, Ordering::SeqCst);
    };
    acquire_gated(&store, &provider, root, release).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let (dead_start, dead_opened, _) = a
        .timeline()
        .first()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("A opened its range"))?;
    let dead_end = dead_start + total / 2;
    let extra_opened = b
        .timeline()
        .into_iter()
        .skip(1)
        .filter(|&(start, _, _)| start > dead_start && start < dead_end)
        .map(|(_, opened, _)| opened)
        .min()
        .ok_or_else(|| anyhow::anyhow!("B took A's remainder"))?;
    // B's own range holds it for 5 s; the retry clock starts the
    // remainder long before that.
    assert!(
        extra_opened <= dead_opened + 2 * super::GROWTH_RETRY,
        "the remainder started on the retry clock, not when B's range ended"
    );
    if let Some(&(_, refault, _)) = a.timeline().get(1) {
        assert!(
            extra_opened < refault,
            "the remainder started before A came back to fault again"
        );
    }
    assert!(count.granted() >= 1, "B grew an extra stream");
    assert_eq!(count.released(), count.granted());
    Ok(())
}

/// While a queued range waits and every `grow` for it is refused, the
/// loop asks again at least once per [`GROWTH_RETRY`], never on a wait
/// that grows. A caller that holds a freed stream for a lane that waits
/// lets the hold lapse once the lane stops asking (#2341), so a longer
/// wait between asks would drop a hold the lane still needs.
#[tokio::test(start_paused = true)]
async fn a_refused_grow_is_asked_again_every_growth_retry() -> anyhow::Result<()> {
    use std::sync::PoisonError;
    use std::sync::atomic::{AtomicBool, Ordering};

    let data = blob(32 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    let b = busy(&data, &lb)?;
    let free = Arc::new(AtomicBool::new(false));
    let asks = Arc::new(Mutex::new(Vec::new()));
    let (grant, on_ask) = (Arc::clone(&free), Arc::clone(&asks));
    let widen = super::LaneWiden::new(
        move |kind| {
            let granted = match kind {
                super::GrowFor::Restart => true,
                super::GrowFor::Extra => grant.swap(false, Ordering::SeqCst),
            };
            if kind == super::GrowFor::Extra {
                on_ask
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((tokio::time::Instant::now(), granted));
            }
            granted
        },
        || {},
    );
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, None);
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None), cand_b])?;
    let provider = FaultLog {
        inner: &lanes,
        faulted: Mutex::new(Vec::new()),
    };
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    // A's remainder waits for a stream for 4 s, inside B's 5 s range, so
    // only the retry clock asks for it meanwhile.
    let release = async {
        while faults_of(&provider, 0xA1) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_secs(4)).await;
        free.store(true, Ordering::SeqCst);
    };
    acquire_gated(&store, &provider, root, release).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let asks = asks.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let refused: Vec<_> = asks
        .iter()
        .take_while(|(_, granted)| !granted)
        .map(|(at, _)| *at)
        .collect();
    assert!(
        refused.len() >= 4,
        "the remainder was asked for each second while it waited: {asks:?}"
    );
    for pair in refused.windows(2) {
        if let [before, after] = pair {
            assert!(
                after.saturating_duration_since(*before)
                    <= super::GROWTH_RETRY + Duration::from_millis(10),
                "a refused grow was asked again only after {:?}",
                after.saturating_duration_since(*before)
            );
        }
    }
    assert!(
        asks.iter().any(|(_, granted)| *granted),
        "the freed stream took the remainder"
    );
    Ok(())
}

/// A pass arms the growth retry when a `grow` granted nothing, or when a
/// range had no lane to ask while a running lane has a [`LaneWiden`]. A
/// fetch with no `LaneWiden`, such as a blob `decdn get`, arms none for a range
/// with no lane to ask, and a pass with nothing waiting clears the wait.
#[test]
fn a_pass_retries_while_a_lane_can_still_grow() {
    use super::{GROWTH_RETRY, Growth, GrowthPass};
    let pass = |refused, no_candidate, growable| GrowthPass {
        waiting: vec![(0, MIB)],
        refused,
        no_candidate,
        growable,
    };
    let now = super::Instant::now();
    let cases = [
        (pass(0, 1, false), None),
        (pass(0, 1, true), Some(now + GROWTH_RETRY)),
        (pass(1, 0, false), Some(now + GROWTH_RETRY)),
    ];
    for (p, want) in cases {
        let mut growth = Growth::new(now);
        growth.passed(now, [0; 32], p);
        assert_eq!(growth.retry_at, want);
    }
    let mut growth = Growth::new(now);
    growth.passed(now, [0; 32], pass(0, 1, true));
    let empty = GrowthPass {
        waiting: Vec::new(),
        refused: 0,
        no_candidate: 0,
        growable: true,
    };
    growth.passed(now, [0; 32], empty);
    assert_eq!(growth.retry_at, None);
    assert!(growth.waiting.is_empty());
}

/// A lane's own worker drains every queued range in turn and never ends
/// between them, so no worker end asks for growth. The first pass runs
/// as the lane starts, before its worker holds a range, and finds no busy
/// lane to ask. The loop asks again on its retry clock, and that one pass
/// takes every stream the lane's hook grants for the queue (#2252).
#[tokio::test(start_paused = true)]
async fn a_queue_one_lane_drains_grows_an_extra_stream() -> anyhow::Result<()> {
    let data = blob(16 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data)?
        .slow_finish(Duration::from_secs(2))
        .paying(Arc::clone(&la));
    let (widen, count) = counting_widen(2);
    let mut cand_a = candidate(a.clone(), la, 0xA1, None);
    cand_a.widen = Some(widen);
    let provider = StaticSources::new(vec![cand_a])?;
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let mut set = SourceSet::new(&provider, root, Arc::default(), provider.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    let runs: Vec<(u64, u64)> = (0..6).map(|i| (i * 2 * MIB, MIB)).collect();
    acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &runs,
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: None,
            max_lanes: 1,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
            min_throughput_bps: None,
        },
    )
    .await?;
    let present = ranges_content_len(&store.present_ranges().await?, total);
    assert_eq!(present, 6 * MIB, "every queued run landed");

    let legs = a.timeline();
    let most_at_once = legs
        .iter()
        .map(|&(_, at, _)| {
            legs.iter()
                .filter(|&&(_, opened, finished)| {
                    opened <= at && finished.is_none_or(|end| at < end)
                })
                .count()
        })
        .max()
        .unwrap_or(0);
    assert_eq!(
        most_at_once, 3,
        "the own stream and both granted extras ran at once: {legs:?}"
    );
    let opened: Vec<_> = legs.iter().map(|&(_, at, _)| at).collect();
    assert_eq!(
        opened.get(1),
        opened.get(2),
        "one growth pass opened both extra streams: {legs:?}"
    );
    assert_eq!(count.peak(), 2, "the lane held both granted streams");
    // The growth pass asks for extra streams. The own worker may later
    // park while its extras finish and take its stream back as a
    // restart.
    let first_grants: Vec<_> = count
        .calls()
        .into_iter()
        .filter(|(_, granted)| *granted)
        .map(|(kind, _)| kind)
        .take(2)
        .collect();
    assert_eq!(
        first_grants,
        [super::GrowFor::Extra, super::GrowFor::Extra],
        "a busy lane asks for extra streams: {:?}",
        count.calls()
    );
    assert_eq!(count.released(), count.granted());
    Ok(())
}

/// A lane with a [`super::LaneWiden`] gives its lease back when its own
/// worker faults, while the fetch still runs, so a sibling fetch can use
/// that stream. When the lane starts again in the same acquire, it does so
/// on a stream its `grow` grants, and gives that back too.
#[tokio::test(start_paused = true)]
async fn a_lanes_lease_is_released_when_its_own_worker_ends() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    // A faults once, 1 MiB in, and serves every later stream. B is busy
    // long enough for A to come back from its cooldown.
    let a = ScriptedSource::new(data.clone())?
        .fault_once_after(MIB as usize, || anyhow::anyhow!("scripted reset"))
        .paying(Arc::clone(&la));
    let b = busy(&data, &lb)?;
    let dropped_a = Arc::new(Mutex::new(None));
    let (widen, count) = counting_widen(1);
    let mut cand_a = candidate(a.clone(), la, 0xA1, None);
    cand_a.lease = LaneLease::new(DropStamp(Arc::clone(&dropped_a)));
    cand_a.widen = Some(widen);
    let provider = StaticSources::new(vec![cand_a, candidate(b.clone(), lb, 0xB2, None)])?;
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let released_mid_fetch = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let on_progress = {
        let seen = Arc::clone(&released_mid_fetch);
        let dropped_a = Arc::clone(&dropped_a);
        move |_position: u64, _total: u64| {
            if dropped_a.lock().is_ok_and(|at| at.is_some()) {
                seen.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    };
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            on_progress: Some(&on_progress),
            ..Knobs::lanes(2)
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    assert!(
        released_mid_fetch.load(std::sync::atomic::Ordering::SeqCst),
        "A's lease was released while the fetch still ran"
    );
    assert!(
        a.timeline().len() >= 2,
        "A started again after its cooldown"
    );
    assert!(
        count.granted() >= 1,
        "A started again on a stream its grow granted"
    );
    assert_eq!(
        count.peak(),
        1,
        "A's restart holds one grant, and A runs no extra beside it"
    );
    assert_eq!(count.released(), count.granted());
    Ok(())
}

/// A lane with a [`super::LaneWiden`] gives its lease back while its own
/// worker parks with nothing to take, so a sibling fetch can use that
/// stream while a peer lane drains the rest (#2252). A finishes its half
/// fast; B's half is too small to steal from and stalls, so A parks.
#[tokio::test(start_paused = true)]
async fn a_parked_lane_gives_its_stream_back() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&la));
    let b = busy(&data, &lb)?;
    let dropped_a = Arc::new(Mutex::new(None));
    let (widen, count) = counting_widen(1);
    let mut cand_a = candidate(a.clone(), la, 0xA1, None);
    cand_a.lease = LaneLease::new(DropStamp(Arc::clone(&dropped_a)));
    cand_a.widen = Some(widen);
    let provider = StaticSources::new(vec![cand_a, candidate(b.clone(), lb, 0xB2, None)])?;
    let (root, _) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, a.total_bytes());
    let released_mid_fetch = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let on_progress = {
        let seen = Arc::clone(&released_mid_fetch);
        let dropped_a = Arc::clone(&dropped_a);
        move |_position: u64, _total: u64| {
            if dropped_a.lock().is_ok_and(|at| at.is_some()) {
                seen.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    };
    run_acquire_with(
        &store,
        &provider,
        root,
        &BudgetPacer::new(),
        &no_funding(),
        Knobs {
            on_progress: Some(&on_progress),
            ..Knobs::lanes(2)
        },
    )
    .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    assert_eq!(a.timeline().len(), 1, "A fetched its half on one stream");
    assert!(
        released_mid_fetch.load(std::sync::atomic::Ordering::SeqCst),
        "A's lease was released while B still drained its half"
    );
    assert!(
        count
            .calls()
            .iter()
            .all(|(kind, _)| *kind == super::GrowFor::Restart),
        "a parked lane takes a stream back only as a restart: {:?}",
        count.calls()
    );
    assert_eq!(count.released(), count.granted());
    Ok(())
}

/// A node that refuses every extra stream of a busy lane is asked less
/// and less often: the lane waits from `GROWTH_RETRY`, doubling, before
/// it is asked again, whatever else wakes the loop.
#[tokio::test(start_paused = true)]
async fn a_node_refusing_every_extra_stream_is_asked_less_often() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    let b = ScriptedSource::new(data.clone())?
        .stall_after(MIB, Duration::from_secs(20))
        .refusing_opens_from(1, || anyhow::anyhow!("scripted overload"))
        .paying(Arc::clone(&lb));
    let (widen, count) = counting_widen(1);
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, None);
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None), cand_b])?;
    let (root, total) = (a.root(), a.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let fetch = acquire_over(&store, &lanes, lanes.holders(), root, 2);
    let ended = tokio::time::timeout(Duration::from_secs(16), fetch).await;
    assert!(ended.is_err(), "B's own range outlasts the window");

    let extras: Vec<tokio::time::Instant> = b
        .timeline()
        .into_iter()
        .skip(1)
        .map(|(_, opened, _)| opened)
        .collect();
    let gaps: Vec<Duration> = extras
        .windows(2)
        .filter_map(|pair| Some(pair.get(1)?.duration_since(*pair.first()?)))
        .collect();
    assert!(
        (3..=5).contains(&extras.len()),
        "B's extra stream was asked at 0, 1, 3, 7 and 15 s: {gaps:?}"
    );
    for pair in gaps.windows(2) {
        if let [shorter, longer] = pair {
            assert!(
                *longer >= *shorter * 2,
                "each wait doubles the last: {gaps:?}"
            );
        }
    }
    assert_eq!(count.released(), count.granted());
    Ok(())
}

/// A busy partial holder whose node cannot serve a faulted lane's
/// remainder by pull-through refuses it on its extra stream with
/// `NotFound`. Those refusals bar it from pull-through as on its own
/// stream, so it is asked for the remainder at most
/// [`ABSENT_AFTER_NOT_FOUND`] times while the bar lasts.
///
/// [`ABSENT_AFTER_NOT_FOUND`]: crate::source_set::ABSENT_AFTER_NOT_FOUND
#[tokio::test(start_paused = true)]
async fn extra_stream_refusals_of_an_uncovered_range_bar_the_lane() -> anyhow::Result<()> {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let n = num_blocks(total);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    let b = ScriptedSource::new(data.clone())?
        .stall_after(MIB, Duration::from_mins(1))
        .refusing_blocks(&[0], || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound))
        })
        .paying(Arc::clone(&lb));
    let (widen, count) = counting_widen(1);
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, Some(cov(n, &[1])));
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![candidate(a.clone(), la, 0xA1, None), cand_b])?;
    let root = a.root();
    let (store, _dir) = fresh_store(root, total);
    let fetch = acquire_over(&store, &lanes, lanes.holders(), root, 2);
    let ended = tokio::time::timeout(Duration::from_secs(50), fetch).await;
    assert!(ended.is_err(), "B's own range outlasts the window");

    let block0 = b
        .opened_ranges()
        .into_iter()
        .filter(|&(start, _)| start < DISCOVERY_BLOCK_BYTES)
        .count();
    assert!(block0 >= 1, "B grew an extra stream for A's remainder");
    assert!(
        block0 <= crate::source_set::ABSENT_AFTER_NOT_FOUND as usize,
        "B was asked for the uncovered remainder {block0} times"
    );
    assert_eq!(count.released(), count.granted());
    Ok(())
}

/// A lane that faults and finds no free stream to start again on tries
/// again each `GROWTH_RETRY`, not on a growing build backoff, and starts
/// once a sibling fetch frees a stream. The freed stream is the last free
/// one, which an extra stream may not take: the start asks for it as a
/// restart. Every grant comes back.
#[tokio::test(start_paused = true)]
async fn a_lane_refused_a_stream_starts_again_once_one_frees() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let data = blob(16 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = ScriptedSource::new(data.clone())?
        .fault_once_after(MIB as usize, || anyhow::anyhow!("scripted reset"))
        .paying(Arc::clone(&la));
    let free = Arc::new(AtomicUsize::new(0));
    let (widen, count) = shared_widen(&free, 1);
    let mut cand_a = candidate(a.clone(), la, 0xA1, None);
    cand_a.widen = Some(widen);
    let lanes = StaticSources::new(vec![cand_a])?;
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let freed_after = Duration::from_secs(20);
    let freed = async {
        tokio::time::sleep(freed_after).await;
        free.fetch_add(1, Ordering::SeqCst);
    };
    let started = tokio::time::Instant::now();
    let fetch = acquire_over(&store, &lanes, lanes.holders(), root, 1);
    let (fetched, ()) = tokio::time::timeout(
        Duration::from_mins(5),
        futures_util::future::join(fetch, freed),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fetch stalled"))?;
    fetched?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let (_, restarted, _) = a
        .timeline()
        .get(1)
        .copied()
        .ok_or_else(|| anyhow::anyhow!("A started again"))?;
    let late = restarted
        .duration_since(started)
        .saturating_sub(freed_after);
    assert!(
        late <= super::GROWTH_RETRY,
        "A started again within a retry of the freed stream, {late:?} after"
    );
    let calls = count.calls();
    let restarts = calls
        .iter()
        .filter(|(kind, _)| *kind == super::GrowFor::Restart)
        .count();
    assert!(
        restarts <= 25,
        "A asked for a stream to start again on about once a second: {restarts}"
    );
    let granted: Vec<_> = calls
        .iter()
        .filter(|(_, granted)| *granted)
        .map(|(kind, _)| *kind)
        .collect();
    assert_eq!(granted, [super::GrowFor::Restart], "{calls:?}");
    assert_eq!(count.released(), count.granted());
    Ok(())
}

/// The most extra streams busy lane B holds at once while two dead lanes'
/// remainders wait, with a hook that grants up to `grants` streams at once,
/// as `(peak, granted, released)`.
async fn peak_extras_for_two_remainders(grants: usize) -> anyhow::Result<(usize, usize, usize)> {
    let data = blob(48 * MIB as usize);
    let la = Arc::new(PoolLedger::new(Cumulative::default()));
    let lc = Arc::new(PoolLedger::new(Cumulative::default()));
    let lb = Arc::new(PoolLedger::new(Cumulative::default()));
    let a = dead_after_first_mib(&data, &la)?;
    let c = dead_after_first_mib(&data, &lc)?;
    let b = busy(&data, &lb)?;
    let (widen, count) = counting_widen(grants);
    let mut cand_b = candidate(b.clone(), Arc::clone(&lb), 0xB2, None);
    cand_b.widen = Some(widen);
    let lanes = StaticSources::new(vec![
        candidate(a.clone(), la, 0xA1, None),
        candidate(c.clone(), lc, 0xC3, None),
        cand_b,
    ])?;
    let (root, total) = (a.root(), a.total_bytes());
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &lanes, lanes.holders(), root, 3).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok((count.peak(), count.granted(), count.released()))
}

/// A busy lane runs as many extra workers as its hook grants, one per
/// waiting range: with two dead lanes' remainders queued it holds more
/// than one extra stream at once, never more than the hook grants, and
/// with a hook that grants one it never holds more (#2252).
#[tokio::test(start_paused = true)]
async fn a_busy_lane_runs_as_many_extra_streams_as_granted() -> anyhow::Result<()> {
    let (peak, granted, released) = peak_extras_for_two_remainders(3).await?;
    assert!(
        (2..=3).contains(&peak),
        "B held several extra streams at once, within its grant: {peak}"
    );
    assert_eq!(released, granted);

    let (peak, granted, released) = peak_extras_for_two_remainders(1).await?;
    assert!(granted >= 1, "B grew an extra stream");
    assert_eq!(
        peak, 1,
        "B held no more extra streams than its hook granted"
    );
    assert_eq!(released, granted);
    Ok(())
}

/// A store that fails `missing_ranges` once `fail` is set: a local disk or
/// store fault in the middle of a unit.
struct FailingMissing {
    inner: ClientRangedStore,
    fail: std::sync::atomic::AtomicBool,
}

impl RangedStore for FailingMissing {
    fn total_bytes(&self) -> u64 {
        self.inner.total_bytes()
    }

    fn present_ranges(&self) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        self.inner.present_ranges()
    }

    fn missing_ranges(
        &self,
        byte_offset: u64,
        byte_len: u64,
    ) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async {
                Err(decdn_bao_range::RangedStoreError::Backend(Box::from(
                    "injected store read fault",
                )))
            });
        }
        self.inner.missing_ranges(byte_offset, byte_len)
    }

    fn admit(
        &self,
        range: decdn_bao_range::AlignedRange,
        bao_bytes: bytes::Bytes,
    ) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.inner.admit(range, bao_bytes)
    }

    fn read(&self, offset: u64, len: u64) -> decdn_bao_range::RangedFuture<'_, bytes::Bytes> {
        self.inner.read(offset, len)
    }

    fn is_complete(&self) -> decdn_bao_range::RangedFuture<'_, bool> {
        self.inner.is_complete()
    }

    fn finalize(&self) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.inner.finalize()
    }
}

impl crate::source::IngestStore for FailingMissing {
    fn ingest_stream<'a, R>(
        &'a self,
        range: &'a decdn_bao_range::AlignedRange,
        reader: R,
        on_progress: Option<&'a (dyn Fn(u64) + Send + Sync)>,
        claimed_total: u64,
        stop_at: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> crate::source::IngestFuture<'a, R>
    where
        R: crate::BaoRangeReader + 'a,
    {
        crate::source::IngestStore::ingest_stream(
            &self.inner,
            range,
            reader,
            on_progress,
            claimed_total,
            stop_at,
        )
    }

    fn proven(&self) -> Option<u64> {
        self.inner.proven()
    }
}

/// A store that cannot read its own record while the watchdog checks a
/// stalled unit is this process's fault (#2213): the acquire ends with
/// that error as a command-wide fatal, and the source is not cooled.
#[tokio::test(start_paused = true)]
async fn a_store_read_error_in_the_watchdog_is_our_fault() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let src = ScriptedSource::new(data)?
        .stall_after(MIB, Duration::from_mins(1))
        .paying(Arc::clone(&ledger));
    let (root, total) = (src.root(), src.total_bytes());
    let (inner, _dir) = fresh_store(root, total);
    let store = FailingMissing {
        inner,
        fail: std::sync::atomic::AtomicBool::new(false),
    };
    let provider = StaticSources::new(vec![candidate(src, ledger, 0xA1, None)])?;
    let health: Arc<PeerHealth> = Arc::default();
    let mut set = SourceSet::new(&provider, root, Arc::clone(&health), provider.holders());
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let gate = recovery_gate();
    let (pacer, funder) = (BudgetPacer::new(), no_funding());
    let whole = [(0, total)];
    let env = AcquireEnv {
        pacer: &pacer,
        funder: &funder,
        recovery: &gate,
        credentials: None,
        max_lanes: 1,
        stop: &stop,
        on_progress: None,
        ledgers: None,
        pacing: None,
        max_blob_bytes: 0,
        run: None,
        min_throughput_bps: None,
    };
    let fetch = acquire(
        AcquireTarget {
            store: &store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &whole,
        },
        &mut set,
        &env,
    );
    // The unit stalls after its first MiB; the store breaks before the
    // lane watchdog's next check.
    let breaks = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        store.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        std::future::pending::<()>().await;
    };
    let err = tokio::select! {
        res = fetch => res.err().ok_or_else(|| anyhow::anyhow!("a broken store must end it"))?,
        () = breaks => unreachable!("never resolves"),
    };
    assert!(
        format!("{err:#}").contains("injected store read fault"),
        "{err:#}"
    );
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command), "{err:#}");
    assert_eq!(
        health.health(Address::repeat_byte(0xA1)),
        Health::Healthy { streak: 0 },
        "the source is not cooled for our fault"
    );
    Ok(())
}

/// A provider that builds its one holder's lane from the credential slot's
/// current key, with one ledger and one context per signer, as a run registry
/// keys its lanes by `(pool, signer, provider)`.
struct SlotSources {
    slot: crate::CredentialSlot,
    source: ScriptedSource,
    lanes: Arc<Mutex<std::collections::HashMap<Address, crate::LaneHandle>>>,
    /// The capability caps the lane's context held as each lane was built.
    builds: Mutex<Vec<u64>>,
    /// The streams a lane may take beyond its own.
    extras: usize,
}

const SLOT_PROVIDER: u8 = 0xA1;

impl SlotSources {
    fn new(slot: &crate::CredentialSlot, source: ScriptedSource) -> Self {
        Self {
            slot: slot.clone(),
            source,
            lanes: Arc::default(),
            builds: Mutex::default(),
            extras: 0,
        }
    }

    /// Lanes that take up to `extras` streams beyond their own.
    const fn with_extras(mut self, extras: usize) -> Self {
        self.extras = extras;
        self
    }

    /// Another fetch of the same run: `source`, on this provider's lanes.
    fn sibling(&self, source: ScriptedSource) -> Self {
        Self {
            lanes: Arc::clone(&self.lanes),
            ..Self::new(&self.slot, source)
        }
    }

    /// The cap of the capability the lane on `signer` presents when it opens.
    fn presented_cap(&self, signer: Address) -> Option<u64> {
        let lanes = self.lanes.lock().unwrap();
        let ctx = lanes.get(&signer)?.ctx.lock().unwrap();
        Some(ctx.capability.as_ref()?.capability.spending_cap)
    }

    fn holder() -> crate::Holder {
        crate::Holder {
            provider: Address::repeat_byte(SLOT_PROVIDER),
            coverage: None,
            rank: 0.0,
            discovered_holder: true,
            role: crate::SourceRole::Node,
            over_limit: None,
        }
    }

    /// Every ledger built, one per signer.
    fn ledgers(&self) -> Vec<(Address, Arc<PoolLedger>)> {
        self.lanes
            .lock()
            .unwrap()
            .iter()
            .map(|(signer, lane)| (*signer, Arc::clone(&lane.ledger)))
            .collect()
    }
}

impl crate::SourceProvider for SlotSources {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(vec![Self::holder()]) })
    }

    fn connect<'a>(
        &'a self,
        _holder: &'a crate::Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        let credential = self.slot.current();
        let signer = credential.signer.address();
        self.builds
            .lock()
            .unwrap()
            .push(credential.capability.capability.spending_cap);
        let mut ctx = ctx_with(SLOT_PROVIDER, U256::from(u128::MAX));
        ctx.pool_id = credential.capability.capability.pool_id;
        ctx.client_signer = credential.signer;
        ctx.capability = Some(credential.capability);
        let handle = self
            .lanes
            .lock()
            .unwrap()
            .entry(signer)
            .or_insert_with(|| crate::LaneHandle {
                ledger: Arc::new(PoolLedger::new(Cumulative::default())),
                ctx: Arc::new(Mutex::new(ctx)),
            })
            .clone();
        let mut lane = candidate_ctx(
            self.source.clone().paying(Arc::clone(&handle.ledger)),
            handle.ledger,
            handle.ctx,
            None,
        );
        if self.extras > 0 {
            lane.widen = Some(counting_widen(self.extras).0);
        }
        Box::pin(async move { Ok(lane) })
    }
}

/// A capability for a fresh key, capped at `spending_cap`, a day from expiry.
fn delegate(spending_cap: u64) -> crate::Credential {
    delegate_key(
        alloy::signers::local::PrivateKeySigner::random(),
        spending_cap,
    )
}

/// [`delegate`] for the key `signer`.
fn delegate_key(
    signer: alloy::signers::local::PrivateKeySigner,
    spending_cap: u64,
) -> crate::Credential {
    let capability = decdn_incentive::Capability {
        signer: signer.address(),
        spending_cap,
        pool_id: B256::repeat_byte(0x11),
        expiry: crate::credential::unix_now() + 24 * 60 * 60,
    }
    .sign(
        &signer,
        &decdn_incentive::operator_registry_domain(1, Address::ZERO),
    )
    .unwrap();
    crate::Credential {
        signer: Arc::new(signer),
        capability,
    }
}

fn slot_for(credential: &crate::Credential, wait: Duration) -> crate::CredentialSlot {
    crate::CredentialSlot::new(
        Arc::clone(&credential.signer),
        credential.capability.clone(),
    )
    .unwrap()
    .with_swap_wait(wait)
}

/// Acquire the whole `root` blob from `provider` as a delegate under `slot`.
async fn acquire_delegated(
    store: &ClientRangedStore,
    provider: &SlotSources,
    root: [u8; 32],
) -> anyhow::Result<()> {
    acquire_delegated_in_run(store, provider, root, None).await
}

/// [`acquire_delegated`] as one fetch of a run whose demand is `run`.
async fn acquire_delegated_in_run(
    store: &ClientRangedStore,
    provider: &SlotSources,
    root: [u8; 32],
    run: Option<&crate::RunDemand>,
) -> anyhow::Result<()> {
    acquire_delegated_ranges(store, provider, root, run, &[(0, store.total_bytes())]).await
}

/// [`acquire_delegated_in_run`] for `ranges` of the blob alone.
async fn acquire_delegated_ranges(
    store: &ClientRangedStore,
    provider: &SlotSources,
    root: [u8; 32],
    run: Option<&crate::RunDemand>,
    ranges: &[(u64, u64)],
) -> anyhow::Result<()> {
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    acquire_delegated_on(store, provider, root, run, ranges, &stop).await
}

/// [`acquire_delegated_ranges`] on the stop policy `stop`.
async fn acquire_delegated_on(
    store: &ClientRangedStore,
    provider: &SlotSources,
    root: [u8; 32],
    run: Option<&crate::RunDemand>,
    ranges: &[(u64, u64)],
    stop: &StopPolicy,
) -> anyhow::Result<()> {
    let total = store.total_bytes();
    let mut set = SourceSet::new(provider, root, Arc::default(), vec![SlotSources::holder()]);
    let gate = RecoveryGate::with_settle(Duration::ZERO);
    acquire(
        AcquireTarget {
            store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges,
        },
        &mut set,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &no_funding(),
            recovery: &gate,
            credentials: Some(&provider.slot),
            max_lanes: 1,
            stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run,
            min_throughput_bps: None,
        },
    )
    .await
}

fn cap_rejection() -> anyhow::Error {
    anyhow::Error::new(UpstreamVoucherRejected {
        reason: decdn_protocol::client::VoucherRejectReason::SpendingCapExhausted,
        bundle: None,
    })
}

/// A swap mid-stream ends the lane on the old key at a voucher boundary, paid
/// for what it received. A new lane under the new key resumes at the
/// delivered frontier, so every delivered byte is paid once and no byte is
/// fetched twice.
#[tokio::test(start_paused = true)]
async fn a_swap_mid_stream_retires_the_old_lane_paid_and_resumes_under_the_new_key()
-> anyhow::Result<()> {
    let data = blob(4 * 1024 * 1024);
    let source = ScriptedSource::new(data.clone())?.throttled(Duration::from_millis(5));
    let (root, total) = (source.root(), source.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let (old, new) = (delegate(u64::MAX), delegate(u64::MAX));
    let slot = slot_for(&old, Duration::ZERO);
    let provider = SlotSources::new(&slot, source.clone());

    let swap = async {
        while source.delivered_bytes() < 1024 * 1024 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        slot.swap(Arc::clone(&new.signer), new.capability.clone())
            .unwrap();
    };
    let (fetched, ()) = tokio::join!(acquire_delegated(&store, &provider, root), swap);
    fetched?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);

    let opened = source.opened_ranges();
    assert_eq!(
        opened.first().map(|&(start, _)| start),
        Some(0),
        "{opened:?}"
    );
    let resumed = opened.get(1).map_or(0, |&(start, _)| start);
    assert!(
        resumed >= 1024 * 1024 / 2 && resumed < total,
        "the new lane resumes at the delivered frontier: {opened:?}"
    );
    let ledgers = provider.ledgers();
    assert_eq!(ledgers.len(), 2, "one lane per key");
    assert_eq!(
        source.delivered_bytes(),
        total,
        "no content byte is delivered twice"
    );
    // One whole-blob fetch on one lane is the price of the blob's wire.
    let baseline = {
        let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
        let once = ScriptedSource::new(data)?.paying(Arc::clone(&ledger));
        let (single, _dir) = fresh_store(root, total);
        let sources = StaticSources::new(vec![candidate(once, Arc::clone(&ledger), 0xB2, None)])?;
        acquire_under(&single, &sources, root, &no_funding(), &RecoveryGate::new()).await?;
        ledger.committed().bytes
    };
    let paid: U256 = ledgers
        .iter()
        .map(|(_, ledger)| ledger.committed().bytes)
        .fold(U256::ZERO, U256::saturating_add);
    assert!(paid >= baseline, "UNDER-PAY: paid {paid} of {baseline}");
    assert!(
        paid <= baseline + U256::from(64 * 1024),
        "DOUBLE-PAY: paid {paid} for a blob whose wire costs {baseline}"
    );
    for (signer, ledger) in &ledgers {
        assert!(
            ledger.committed().bytes > U256::ZERO,
            "the lane on {signer} paid for what it received"
        );
    }
    Ok(())
}

/// A swap to a larger capability for the same key, mid-stream, ends each
/// stream at a voucher boundary and opens the rest under the new capability,
/// on the lane it has: one build, one ledger, no byte fetched twice. Two
/// fetches of a run share the lane and its context, and whichever restarts
/// first loses nothing of what the other still has to fetch.
#[tokio::test(start_paused = true)]
async fn a_swap_to_the_same_key_goes_on_under_the_new_capability() -> anyhow::Result<()> {
    let (old_cap, new_cap) = (1 << 40, 1 << 41);
    // The second fetch's source is slower, so the two stop at different times.
    let (near_data, far_data) = (blob(4 * 1024 * 1024), vec![0x5A; 4 * 1024 * 1024]);
    let near = ScriptedSource::new(near_data.clone())?.throttled(Duration::from_millis(5));
    let far = ScriptedSource::new(far_data.clone())?.throttled(Duration::from_millis(11));
    let (near_store, near_dir) = fresh_store(near.root(), near.total_bytes());
    let (far_store, far_dir) = fresh_store(far.root(), far.total_bytes());
    let old = delegate(old_cap);
    let signer = old.signer.address();
    let new = delegate_key((*old.signer).clone(), new_cap);
    let slot = slot_for(&old, Duration::ZERO);
    let near_lanes = SlotSources::new(&slot, near.clone());
    let far_lanes = near_lanes.sibling(far.clone());

    let swap = async {
        while near.delivered_bytes() < 1024 * 1024 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        slot.swap(Arc::clone(&new.signer), new.capability.clone())
            .unwrap();
    };
    let (near_done, far_done, ()) = tokio::join!(
        acquire_delegated(&near_store, &near_lanes, near.root()),
        acquire_delegated(&far_store, &far_lanes, far.root()),
        swap
    );
    near_done?;
    far_done?;
    near_store.finalize().await?;
    far_store.finalize().await?;
    assert_eq!(std::fs::read(near_dir.path().join("b"))?, near_data);
    assert_eq!(std::fs::read(far_dir.path().join("b"))?, far_data);

    for (name, source, lanes) in [("near", &near, &near_lanes), ("far", &far, &far_lanes)] {
        let opened = source.opened_ranges();
        assert!(
            opened
                .get(1)
                .is_some_and(|&(start, _)| start > 0 && start < source.total_bytes()),
            "{name}: the swap ends the first stream, and a second resumes: {opened:?}"
        );
        assert_eq!(
            source.delivered_bytes(),
            source.total_bytes(),
            "{name}: no content byte is delivered twice"
        );
        assert_eq!(
            *lanes.builds.lock().unwrap(),
            vec![old_cap],
            "{name}: the lane is kept, not built again"
        );
    }
    assert_eq!(near_lanes.ledgers().len(), 1, "one key, one ledger");
    assert_eq!(
        near_lanes.presented_cap(signer),
        Some(new_cap),
        "the lane presents the new capability"
    );
    Ok(())
}

/// A worker that a swap retires stays retired, on the same key too, after
/// another worker of its lane starts and renews the context they share. Its
/// range still has bytes to re-queue, and a worker that took itself for live
/// would drop them.
#[test]
fn a_retired_worker_stays_retired_once_its_lane_is_renewed() -> anyhow::Result<()> {
    let old = delegate(1_000);
    let slot = slot_for(&old, Duration::ZERO);
    let mut ctx = ctx_with(SLOT_PROVIDER, U256::ZERO);
    ctx.pool_id = slot.pool_id();
    ctx.client_signer = Arc::clone(&old.signer);
    let ctx = Arc::new(Mutex::new(ctx));
    let lane = candidate_ctx(
        ScriptedSource::new(blob(1024))?,
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::clone(&ctx),
        None,
    );
    let first = super::WorkerCredential::start(Some(&slot), &lane);
    assert!(!first.retired(&lane), "no swap yet");

    let new = delegate_key((*old.signer).clone(), 2_000);
    slot.swap(Arc::clone(&new.signer), new.capability)?;
    assert!(first.retired(&lane), "a swap to the same key retires it");
    let second = super::WorkerCredential::start(Some(&slot), &lane);
    assert!(!second.retired(&lane), "the next worker is live");
    assert!(first.retired(&lane), "the first one stays retired");
    Ok(())
}

/// A swap ends every stream of a lane, its extra ones included, and each gives
/// back what it did not receive: every range lands whole, no byte twice.
#[tokio::test(start_paused = true)]
async fn a_swap_to_the_same_key_loses_nothing_on_an_extra_stream() -> anyhow::Result<()> {
    let source = ScriptedSource::new(blob(16 * MIB as usize))?.throttled(Duration::from_millis(60));
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let old = delegate(1 << 40);
    let new = delegate_key((*old.signer).clone(), 1 << 41);
    let slot = slot_for(&old, Duration::ZERO);
    let provider = SlotSources::new(&slot, source.clone()).with_extras(2);
    let runs: Vec<(u64, u64)> = (0..6).map(|i| (i * 2 * MIB, MIB)).collect();

    let swap = async {
        // The lane's own stream and both extra ones have opened, and each has
        // received part of its range.
        while source.opened_ranges().len() < 3 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(source.opened_ranges().len(), 3, "no range is done yet");
        slot.swap(Arc::clone(&new.signer), new.capability.clone())
            .unwrap();
    };
    let (fetched, ()) = tokio::join!(
        acquire_delegated_ranges(&store, &provider, root, None, &runs),
        swap
    );
    fetched?;
    let present = ranges_content_len(&store.present_ranges().await?, total);
    assert_eq!(present, 6 * MIB, "every range landed");
    assert_eq!(
        source.delivered_bytes(),
        6 * MIB,
        "no content byte is delivered twice"
    );
    Ok(())
}

/// Fetch `source`'s blob, its first open's fault held past a swap to the same
/// key or to a new one, with `wait` for a further swap at the exhausted set.
/// The fetch's result, and how long past the fault it ended.
async fn fault_after_a_swap(
    source: ScriptedSource,
    same_key: bool,
    wait: Duration,
) -> anyhow::Result<(anyhow::Result<Vec<u8>>, Duration)> {
    let (release, gate) = tokio::sync::watch::channel(false);
    let source = source.holding_fault(0, gate);
    let (root, total) = (source.root(), source.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let old = delegate(1 << 40);
    let new = if same_key {
        delegate_key((*old.signer).clone(), 1 << 41)
    } else {
        delegate(1 << 41)
    };
    let slot = slot_for(&old, wait);
    let provider = SlotSources::new(&slot, source);
    let swap = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        slot.swap(Arc::clone(&new.signer), new.capability.clone())
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        release.send_replace(true);
        tokio::time::Instant::now()
    };
    let (fetched, faulted_at) = tokio::join!(acquire_delegated(&store, &provider, root), swap);
    let took = faulted_at.elapsed();
    let data = match fetched {
        Ok(()) => {
            store.finalize().await?;
            Ok(std::fs::read(dir.path().join("b"))?)
        }
        Err(err) => Err(err),
    };
    Ok((data, took))
}

/// A refusal of the old credential can arrive after the swap that replaced it:
/// the open was in flight, or the stream live. It says nothing about the new
/// credential, so the node is asked again at once and the fetch completes.
#[tokio::test(start_paused = true)]
async fn a_refusal_of_the_old_credential_after_a_swap_is_not_charged() -> anyhow::Result<()> {
    let unfunded = || anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded));
    let data = blob(1024 * 1024);
    for same_key in [true, false] {
        let source = || ScriptedSource::new(data.clone());
        for (name, source) in [
            ("open, cap", source()?.refusing_open(0, cap_rejection)),
            ("open, funding", source()?.refusing_open(0, unfunded)),
            (
                "stream, cap",
                source()?.fault_once_after(512 * 1024, cap_rejection),
            ),
            (
                "stream, funding",
                source()?.fault_once_after(512 * 1024, unfunded),
            ),
        ] {
            let (fetched, took) =
                fault_after_a_swap(source, same_key, Duration::from_mins(1)).await?;
            let fetched =
                fetched.map_err(|e| anyhow::anyhow!("{name}, same key {same_key}: {e:#}"))?;
            assert_eq!(fetched, data, "{name}, same key {same_key}");
            assert!(
                took < Duration::from_secs(1),
                "{name}, same key {same_key}: the node was held off for {took:?}"
            );
        }
    }
    Ok(())
}

/// A fault that is not about the funding is the node's own, whenever it
/// arrives: the node cools.
#[tokio::test(start_paused = true)]
async fn another_fault_after_a_swap_still_cools_the_node() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let source = ScriptedSource::new(data.clone())?
        .refusing_open(0, || anyhow::anyhow!("the connection was lost"));
    let (fetched, took) = fault_after_a_swap(source, true, Duration::ZERO).await?;
    assert_eq!(fetched?, data);
    assert!(
        took >= crate::health::COOL_BASE / 2,
        "the node was asked again after {took:?}"
    );
    Ok(())
}

/// A node that refuses the new credential too is charged for it: the fetch
/// asks it once under each and ends needing a new capability.
#[tokio::test(start_paused = true)]
async fn a_refusal_of_the_new_credential_is_charged() -> anyhow::Result<()> {
    let source = ScriptedSource::new(blob(1024 * 1024))?.refusing_opens_from(0, cap_rejection);
    let (fetched, _) = fault_after_a_swap(source.clone(), true, Duration::ZERO).await?;
    let err = fetched.err().ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert_matches!(
        err.downcast_ref::<crate::FundingNeeded>(),
        Some(crate::FundingNeeded::NewCapability {
            cause: crate::CapabilityCause::Refused,
            ..
        }),
        "{err:#}"
    );
    assert_eq!(source.opened_ranges().len(), 2, "one open per credential");
    Ok(())
}

/// A delegate whose cap nodes refuse waits for a swap, and a larger capability
/// for the same key ends the wait.
#[tokio::test(start_paused = true)]
async fn a_swap_to_the_same_key_inside_the_wait_resumes_the_fetch() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let source = ScriptedSource::new(data.clone())?.fault_once_after(0, cap_rejection);
    let (root, total) = (source.root(), source.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let old = delegate(1 << 40);
    let new = delegate_key((*old.signer).clone(), 1 << 41);
    let slot = slot_for(&old, Duration::from_mins(1));
    let provider = SlotSources::new(&slot, source.clone());

    let swap = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        slot.swap(Arc::clone(&new.signer), new.capability.clone())
            .unwrap();
    };
    let (fetched, ()) = tokio::join!(acquire_delegated(&store, &provider, root), swap);
    fetched?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert_eq!(
        provider.presented_cap(old.signer.address()),
        Some(1 << 41),
        "the lane presents the new capability"
    );
    Ok(())
}

/// At the exhausted candidate set a delegate waits for a swap. A swap inside
/// the wait gives one more pass under the new key, and the fetch completes.
#[tokio::test(start_paused = true)]
async fn a_swap_inside_the_wait_resumes_the_fetch() -> anyhow::Result<()> {
    let data = blob(1024 * 1024);
    let source = ScriptedSource::new(data.clone())?.fault_once_after(0, cap_rejection);
    let (root, total) = (source.root(), source.total_bytes());
    let (store, dir) = fresh_store(root, total);
    let (old, new) = (delegate(u64::MAX), delegate(u64::MAX));
    let slot = slot_for(&old, Duration::from_mins(1));
    let provider = SlotSources::new(&slot, source.clone());
    let started = tokio::time::Instant::now();

    let swap = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        slot.swap(Arc::clone(&new.signer), new.capability.clone())
            .unwrap();
    };
    let (fetched, ()) = tokio::join!(acquire_delegated(&store, &provider, root), swap);
    fetched?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    assert!(
        started.elapsed() < Duration::from_mins(1),
        "the swap ends the wait"
    );
    assert_eq!(slot.generation(), 1);
    Ok(())
}

/// A halt ends the wait for a swap at once: the wait sends nothing on-chain,
/// so there is nothing to see through.
#[tokio::test(start_paused = true)]
async fn a_halt_ends_the_wait_for_a_swap() -> anyhow::Result<()> {
    let source = ScriptedSource::new(blob(1024 * 1024))?.with_fault_after(0, cap_rejection);
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let slot = slot_for(&delegate(1), Duration::from_mins(1));
    let provider = SlotSources::new(&slot, source);
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let started = tokio::time::Instant::now();

    let halt = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        stop.halt();
    };
    let ranges = [(0, total)];
    let fetch = acquire_delegated_on(&store, &provider, root, None, &ranges, &stop);
    let (fetched, ()) = tokio::join!(fetch, halt);
    let err = fetched.err().ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(
        err.downcast_ref::<crate::stop::Halted>().is_some(),
        "{err:#}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the halt ends the wait, after {:?}",
        started.elapsed()
    );
    Ok(())
}

/// With no swap inside the wait, the delegate ends with a typed
/// `NewCapability` once the wait runs out, naming the pool and the cause.
#[tokio::test(start_paused = true)]
async fn no_swap_inside_the_wait_ends_needing_a_new_capability() -> anyhow::Result<()> {
    let source = ScriptedSource::new(blob(1024 * 1024))?.with_fault_after(0, cap_rejection);
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    // A cap of 1 against a 1 MiB blob at 1 per MB plus one window of 1.
    let credential = delegate(1);
    let slot = slot_for(&credential, Duration::from_secs(10));
    let mut events = slot.funding_events();
    let provider = SlotSources::new(&slot, source);
    let started = tokio::time::Instant::now();

    let err = acquire_delegated(&store, &provider, root)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(
        started.elapsed() >= Duration::from_secs(10),
        "the wait ran out"
    );
    assert_eq!(
        err.downcast_ref::<crate::FundingNeeded>(),
        Some(&crate::FundingNeeded::NewCapability {
            pool: B256::repeat_byte(0x11),
            cause: crate::CapabilityCause::CapSpent,
        }),
        "{err:#}"
    );
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command));
    assert_matches!(
        *events.borrow_and_update(),
        Some(crate::FundingEvent::RunningLow { .. }),
        "the fetch signalled the capability running low"
    );
    Ok(())
}

/// A capability that nodes refuse although it covers the work by the local
/// records, as when the key has spent it elsewhere, waits for a swap too. The
/// fetch asks for it.
#[tokio::test(start_paused = true)]
async fn a_refused_capability_asks_for_the_swap_it_waits_for() -> anyhow::Result<()> {
    let source = ScriptedSource::new(blob(1024 * 1024))?.with_fault_after(0, cap_rejection);
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let slot = slot_for(&delegate(u64::MAX), Duration::from_secs(10));
    let mut events = slot.funding_events();
    let provider = SlotSources::new(&slot, source);

    let err = acquire_delegated(&store, &provider, root)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert_eq!(
        err.downcast_ref::<crate::FundingNeeded>(),
        Some(&crate::FundingNeeded::NewCapability {
            pool: B256::repeat_byte(0x11),
            cause: crate::CapabilityCause::Refused,
        }),
        "{err:#}"
    );
    assert_matches!(
        *events.borrow_and_update(),
        Some(crate::FundingEvent::RunningLow { .. })
    );
    Ok(())
}

/// Nodes that refuse the pool's funding while the capability still covers
/// the work end the fetch at once with `PublisherPool`: only the pool owner
/// can help, so the fetch waits for no swap.
#[tokio::test(start_paused = true)]
async fn a_pool_refusal_under_a_healthy_capability_names_the_publisher_pool() -> anyhow::Result<()>
{
    let source = ScriptedSource::new(blob(1024 * 1024))?.with_fault_after(0, || {
        anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
    });
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let credential = delegate(u64::MAX);
    let slot = slot_for(&credential, Duration::from_mins(1));
    let provider = SlotSources::new(&slot, source);
    let started = tokio::time::Instant::now();

    let err = acquire_delegated(&store, &provider, root)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert!(started.elapsed() < Duration::from_mins(1), "no swap wait");
    assert_eq!(
        err.downcast_ref::<crate::FundingNeeded>(),
        Some(&crate::FundingNeeded::PublisherPool {
            pool: B256::repeat_byte(0x11),
        }),
        "{err:#}"
    );
    assert_eq!(
        *slot.funding_events().borrow(),
        None,
        "the capability is fine"
    );
    Ok(())
}

/// The capability's spend counts every lane the local records hold for its
/// key, not only this fetch's: a key whose cap an earlier fetch at another
/// provider mostly spent ends needing a new capability, not blaming the pool.
#[tokio::test(start_paused = true)]
async fn spend_recorded_at_another_provider_counts_toward_the_cap() -> anyhow::Result<()> {
    let source = ScriptedSource::new(blob(1024 * 1024))?.with_fault_after(0, || {
        anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
    });
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let credential = delegate(1_000);
    let slot = slot_for(&credential, Duration::ZERO);
    slot.record_spend(credential.signer.address(), U256::from(999u64));
    let provider = SlotSources::new(&slot, source);
    let err = acquire_delegated(&store, &provider, root)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert_eq!(
        err.downcast_ref::<crate::FundingNeeded>(),
        Some(&crate::FundingNeeded::NewCapability {
            pool: B256::repeat_byte(0x11),
            cause: crate::CapabilityCause::CapSpent,
        }),
        "{err:#}"
    );
    Ok(())
}

/// A capability that nodes refuse while its local cap and expiry still cover
/// the work reads as refused.
#[tokio::test(start_paused = true)]
async fn a_capability_refused_with_headroom_left_reads_as_refused() -> anyhow::Result<()> {
    let source = ScriptedSource::new(blob(1024 * 1024))?.with_fault_after(0, cap_rejection);
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let credential = delegate(u64::MAX);
    let slot = slot_for(&credential, Duration::ZERO);
    let provider = SlotSources::new(&slot, source);
    let err = acquire_delegated(&store, &provider, root)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("must stop"))?;
    assert_eq!(
        err.downcast_ref::<crate::FundingNeeded>(),
        Some(&crate::FundingNeeded::NewCapability {
            pool: B256::repeat_byte(0x11),
            cause: crate::CapabilityCause::Refused,
        }),
        "{err:#}"
    );
    Ok(())
}

/// An extra stream's fault line is at debug when nothing landed. Otherwise
/// it follows the fault's class (#2331). The error field is sanitized: a
/// lane build's chain error names the RPC URL, which may carry a key.
/// A fault's `landed` reads the store, not the unit's verified counter: a
/// byte the store held at the pick does not count, and a byte two legs
/// delivered, as a healed leg or an owed span re-delivers, counts once.
#[test]
fn landed_counts_each_new_byte_of_the_held_range_once() {
    const K: u64 = 1024;
    // The pick [0, 64K) found [0, 16K) present; a steal left [0, 48K) held.
    let pick_missing = [(16 * K, 48 * K)];
    // 8K of the held range is still missing: 24K is new, however often
    // the legs delivered it, and the present prefix counts for nothing.
    assert_eq!(
        super::landed_within(&pick_missing, 0, 48 * K, 8 * K),
        24 * K
    );
    // Every missing byte of the held range still missing: nothing landed,
    // even when a leg re-delivered the present prefix.
    assert_eq!(super::landed_within(&pick_missing, 0, 48 * K, 32 * K), 0);
    // Two missing runs, the held range ending inside the second.
    assert_eq!(
        super::landed_within(&[(0, 8 * K), (32 * K, 32 * K)], 0, 48 * K, 0),
        24 * K
    );
}

#[test]
fn extra_stream_fault_level_follows_landed_and_class() {
    let range = |landed| crate::source_set::LaneRange {
        offset: 0,
        len: 1024,
        picked_offset: 0,
        picked_len: 1024,
        landed,
        verified: landed,
        requeued: 0,
        past_end: false,
        uncovered: true,
    };
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let refused = anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound));
        super::log_extra_fault(Address::ZERO, [0; 32], range(0), &refused);
        let stall = anyhow::anyhow!("no verified progress for 10s");
        super::log_extra_fault(Address::ZERO, [0; 32], range(0), &stall);
        let reset = anyhow::anyhow!("connection reset");
        super::log_extra_fault(Address::ZERO, [0; 32], range(1), &reset);
        let retry = anyhow::Error::new(crate::fault::LaneBuildFault(anyhow::anyhow!(
            "error sending request for url (https://rpc.example/v3/secret)"
        )));
        super::log_extra_fault(Address::ZERO, [0; 32], range(1), &retry);
    });
    let text = log.text();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 4, "{text}");
    let level = |i: usize| lines.get(i).copied().unwrap_or_default();
    assert!(level(0).contains(" DEBUG "), "a refusal is routine: {text}");
    assert!(level(1).contains(" DEBUG "), "nothing landed: {text}");
    assert!(level(2).contains(" WARN "), "{text}");
    assert!(level(3).contains(" INFO "), "a chain-side retry: {text}");
    assert!(level(3).contains("fault=Transient"), "{text}");
    assert!(!text.contains("secret"), "the RPC URL is stripped: {text}");
}

/// A fetch that is one entry of a larger run prices the running-low signal on
/// the run's outstanding work: a capability that covers the entry but not the
/// rest of the bundle signals running low, and the fetch still completes.
#[tokio::test(start_paused = true)]
async fn the_running_low_signal_prices_the_runs_outstanding_work() -> anyhow::Result<()> {
    let data = blob(4 * 1024 * 1024);
    // A cap of 1000 covers this 4 MiB entry at 1 per MB, plus a window of 640.
    // The throttle keeps the fetch running past the loop's 5 s periodic view.
    for (outstanding, signalled) in [(None, false), (Some(1000 * MIB), true)] {
        let source = ScriptedSource::new(data.clone())?.throttled(Duration::from_millis(50));
        let (root, total) = (source.root(), source.total_bytes());
        let (store, dir) = fresh_store(root, total);
        let credential = delegate(1000);
        let slot = slot_for(&credential, Duration::ZERO);
        let events = slot.funding_events();
        let provider = SlotSources::new(&slot, source);
        let run = outstanding.map(|bytes| {
            let run = crate::RunDemand::default();
            run.plan(bytes);
            run
        });
        acquire_delegated_in_run(&store, &provider, root, run.as_ref()).await?;
        store.finalize().await?;
        assert_eq!(std::fs::read(dir.path().join("b"))?, data);
        assert_eq!(
            matches!(
                *events.borrow(),
                Some(crate::FundingEvent::RunningLow { .. })
            ),
            signalled,
            "outstanding {outstanding:?}"
        );
    }
    Ok(())
}

/// The fetches of one run price the running-low signal at the highest quote
/// any of them got. A fetch whose own holder quotes low still reports the run
/// running low when a sibling's holder quoted high, so a cheap entry never
/// clears the signal an expensive one raised.
#[tokio::test(start_paused = true)]
async fn the_running_low_signal_prices_the_runs_highest_quote() -> anyhow::Result<()> {
    let data = blob(4 * 1024 * 1024);
    // At this fetch's own 1 per MB, a cap of 1000 covers the run's 50 MiB of
    // planned work plus a window of 640; at a sibling's 10 per MB it does not.
    for (sibling_rate, signalled) in [(0, false), (10, true)] {
        let source = ScriptedSource::new(data.clone())?.throttled(Duration::from_millis(50));
        let (root, total) = (source.root(), source.total_bytes());
        let (store, _dir) = fresh_store(root, total);
        let slot = slot_for(&delegate(1000), Duration::ZERO);
        let events = slot.funding_events();
        let provider = SlotSources::new(&slot, source);
        let run = crate::RunDemand::default();
        run.plan(50 * MIB);
        run.quotes.observe(sibling_rate, 0);
        acquire_delegated_in_run(&store, &provider, root, Some(&run)).await?;
        assert_eq!(
            matches!(
                *events.borrow(),
                Some(crate::FundingEvent::RunningLow { .. })
            ),
            signalled,
            "sibling rate {sibling_rate}"
        );
    }
    Ok(())
}

/// Static lanes beside one lane the provider built before the set: the lane
/// that answered a size open, with its pull primed for the first leg. A start
/// takes it through [`crate::SourceProvider::built`], and a `connect` for its
/// provider takes it too, as `LaneSources` does. Every build resolves at
/// once, so a lane that goes through `connect` lands in one batch with every
/// other build.
struct KeptLane<'a> {
    inner: &'a StaticSources<crate::PrimedSource<ScriptedSource>>,
    kept: Mutex<Option<(Address, PrimedLane)>>,
}

/// A lane over a [`crate::PrimedSource`].
type PrimedLane = StreamCandidate<crate::PrimedSource<ScriptedSource>>;

impl KeptLane<'_> {
    /// The kept lane, once, when it is `provider`'s.
    fn take(&self, provider: Address) -> Option<PrimedLane> {
        let mut kept = self
            .kept
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if kept.as_ref().is_some_and(|(p, _)| *p == provider) {
            return kept.take().map(|(_, lane)| lane);
        }
        None
    }
}

impl crate::SourceProvider for KeptLane<'_> {
    type Source = crate::PrimedSource<ScriptedSource>;

    fn discover(&self, hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        self.inner.discover(hash)
    }

    fn connect<'b>(
        &'b self,
        holder: &'b crate::Holder,
        ended: &'b tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'b, StreamCandidate<Self::Source>> {
        match self.take(holder.provider) {
            Some(lane) => Box::pin(async move { Ok(lane) }),
            None => self.inner.connect(holder, ended),
        }
    }

    fn built(&self, provider: Address) -> Option<StreamCandidate<Self::Source>> {
        self.take(provider)
    }
}

/// The lane that answered a size open, with a whole-blob pull primed on it,
/// takes that pull as its first leg although another holder's lane builds at
/// once. The first plan stripes the blob across both lanes, so the kept
/// lane's leg is its own stripe from the blob's start: the primed pull is
/// narrowed to it and stops there, with no second open, and the other lane
/// fetches the rest.
#[tokio::test]
async fn a_size_opens_lane_adopts_its_primed_pull_beside_a_lane_that_builds_at_once()
-> anyhow::Result<()> {
    let data = blob(2 * MIB as usize);
    let (la, lb) = (
        Arc::new(PoolLedger::new(Cumulative::default())),
        Arc::new(PoolLedger::new(Cumulative::default())),
    );
    let a = ScriptedSource::new(data.clone())?.paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let (a_probe, b_probe) = (a.clone(), b.clone());
    let (root, total) = (a.root(), a.total_bytes());
    let primed = crate::PrimedSource::new(a);
    let whole = decdn_bao_range::align_range(0, 0, total)?;
    let (header, reader) = primed.inner().open(root, whole.clone()).await?;
    primed.prime_next(root, whole, header, reader, tokio::time::Instant::now());
    let kept = candidate(primed, la, 0xA1, None);
    let a_provider = kept.ctx.lock().unwrap().provider;
    let inner = StaticSources::new(vec![candidate(crate::PrimedSource::new(b), lb, 0xB2, None)])?;
    // The kept lane is the nearest holder, as the size open's holder is.
    let mut holders = vec![crate::Holder {
        provider: a_provider,
        coverage: None,
        rank: 0.0,
        discovered_holder: true,
        role: crate::SourceRole::Node,
        over_limit: None,
    }];
    holders.extend(inner.holders().into_iter().map(|holder| crate::Holder {
        rank: 1.0,
        ..holder
    }));
    let provider = KeptLane {
        inner: &inner,
        kept: Mutex::new(Some((a_provider, kept))),
    };
    let (store, dir) = fresh_store(root, total);

    acquire_over(&store, &provider, holders, root, 2).await?;
    store.finalize().await?;

    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    let a_opens = a_probe.opened_ranges();
    assert_eq!(
        a_opens.first(),
        Some(&(0, total)),
        "the kept lane's first leg adopts the primed pull: {a_opens:?}"
    );
    assert!(
        a_opens.iter().skip(1).all(|&(offset, _)| offset > 0),
        "the kept lane never opens the blob's start a second time: {a_opens:?}"
    );
    assert!(
        a_probe.stopped_pulls() >= 1,
        "the narrowed pull stops at the end of its stripe"
    );
    let b_opens = b_probe.opened_ranges();
    assert!(
        !b_opens.is_empty() && b_opens.iter().all(|&(offset, _)| offset > 0),
        "the other lane fetches its own stripe, past the blob's start: {b_opens:?}"
    );
    Ok(())
}

/// A blob of any proven size costs the work state the same: the lanes of
/// whole-blob holders cover it with one range each, and a plan, a pick and a
/// steal over all of it, or over its last bytes, end at once in one piece per
/// lane. A walk over the 2^32 blocks of the smaller size takes minutes in a
/// debug build, so nextest's slow-test limit fails it.
#[test]
fn a_huge_blob_plans_and_steals_in_a_few_ranges() -> anyhow::Result<()> {
    use anyhow::Context as _;

    for total in [1u64 << 58, 1 << 63] {
        let tail_start = total - MIB;
        for (want, what) in [((0, 0), "the whole blob"), ((tail_start, 0), "its tail")] {
            let want = super::Want::new(&[want], total);
            let &(start, len) = want.ranges.first().context("one range")?;
            let missing = decdn_bao_range::align_range(start, len, total)?
                .chunk_ranges()
                .clone();
            let mut work = super::Work::new(std::collections::VecDeque::new(), [0; 32], false);
            let holed = Coverage::from_ranges([0..5, 7..num_blocks(total)]);
            let slots = work.seed(&missing, total, &[None, None, Some(holed.clone())])?;
            assert_eq!(work.coverage[slots[0]].ranges().len(), 1);
            assert!(
                work.pending.len() <= 6,
                "{what}: {} pieces",
                work.pending.len()
            );
            assert!(!work.uncovered(total));

            let runs = [(start, len)];
            for &slot in &slots {
                let coverage = work.coverage[slot].clone();
                work.pick(slot, total, &coverage, true, &runs)?
                    .with_context(|| format!("{what}: slot {slot} has a piece"))?;
            }
            work.pending.clear();
            work.clear(slots[0])?;
            let full = Coverage::full(num_blocks(total));
            assert_eq!(
                work.pick(slots[0], total, &full, true, &runs)?.is_some(),
                len > MIB,
                "{what}: only a long range is worth a steal"
            );
        }
    }
    Ok(())
}

/// A partial holder's coverage, as discovery reads it off a `NotFound`
/// refusal, steers the plan: its lane takes the run it covers, and the full
/// holder's lane takes the rest.
#[test]
fn a_partial_holders_coverage_steers_its_lanes_pick() -> anyhow::Result<()> {
    let total = 4 * DISCOVERY_BLOCK_BYTES;
    let partial = cov(4, &[0, 1]);
    let full = Coverage::full(4);
    let mut work = super::Work::new(std::collections::VecDeque::new(), [0; 32], false);
    let all = decdn_bao_range::align_range(0, 0, total)?
        .chunk_ranges()
        .clone();
    let slots = work.seed(&all, total, &[None, Some(partial.clone())])?;
    let (Some(&full_slot), Some(&partial_slot)) = (slots.first(), slots.get(1)) else {
        anyhow::bail!("two slots");
    };
    let missing = [(0, total)];
    let picked = work
        .pick(partial_slot, total, &partial, true, &missing)?
        .ok_or_else(|| anyhow::anyhow!("the partial lane takes its run"))?;
    assert!(!picked.uncovered, "the partial lane takes a run it covers");
    assert!(
        picked.range.fetch_end() <= 2 * DISCOVERY_BLOCK_BYTES,
        "the partial lane's pick stays inside its blocks: {:?}",
        (picked.range.fetch_start(), picked.range.fetch_len())
    );
    let rest = work
        .pick(full_slot, total, &full, true, &missing)?
        .ok_or_else(|| anyhow::anyhow!("the full lane takes the rest"))?;
    assert!(
        rest.range.fetch_start() >= picked.range.fetch_end()
            || rest.range.fetch_end() <= picked.range.fetch_start(),
        "the two picks do not overlap"
    );
    Ok(())
}

/// A count of extra workers left over with no worker running is logged at
/// error with the blob and the count, and cleared so the completion check
/// can pass. A count that running workers account for, or a zero count,
/// stays as it is and logs nothing (#3099).
#[test]
fn settle_lost_extras_clears_only_an_unaccounted_count() {
    let hash = [0x5a; 32];
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let (busy, idle) = tracing::subscriber::with_default(subscriber, || {
        let mut busy = 3;
        super::settle_lost_extras(&mut busy, false, hash);
        let mut idle = 0;
        super::settle_lost_extras(&mut idle, true, hash);
        (busy, idle)
    });
    assert_eq!(busy, 3, "running workers account for the count");
    assert_eq!(idle, 0);
    assert!(log.text().is_empty(), "nothing to settle: {}", log.text());

    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let lost = tracing::subscriber::with_default(subscriber, || {
        let mut lost = 3;
        super::settle_lost_extras(&mut lost, true, hash);
        lost
    });
    assert_eq!(lost, 0, "the lost count is cleared");
    let text = log.text();
    let hex = blake3::Hash::from_bytes(hash).to_hex();
    assert_eq!(text.lines().count(), 1, "one line: {text}");
    assert!(text.contains("ERROR"), "logged at error: {text}");
    assert!(text.contains("extras_running=3"), "with the count: {text}");
    assert!(text.contains(hex.as_str()), "with the blob: {text}");
}

/// Static lanes whose every build but the first holder's takes 20 s.
struct SlowStandbys(StaticSources<ScriptedSource>, std::sync::atomic::AtomicU32);

impl crate::SourceProvider for SlowStandbys {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async move {
            if holder.role == crate::SourceRole::Standby {
                self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(20)).await;
            }
            self.0.connect(holder, ended).await
        })
    }
}

/// While one standby builds its lane, no second standby starts, however many
/// passes the loop makes.
#[tokio::test(start_paused = true)]
async fn one_standby_builds_at_a_time() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let [la, lb, lc] = [(); 3].map(|()| Arc::new(PoolLedger::new(Cumulative::default())));
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, declines)
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lb));
    let c = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lc));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b.clone(), lb, 0xB2, None),
        candidate(c.clone(), lc, 0xC3, None),
    ])?;
    let holders = vec![
        holder_of(&lanes, 0xA1)?,
        standby_of(&lanes, 0xB2)?,
        crate::Holder {
            rank: 0.0,
            ..standby_of(&lanes, 0xC3)?
        },
    ];
    let (store, _dir) = fresh_store(root, total);
    let provider = SlowStandbys(lanes, std::sync::atomic::AtomicU32::new(0));
    acquire_over(&store, &provider, holders, root, 4).await?;
    let builds = provider.1.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(builds, 1, "one standby lane is built");
    assert!(!b.opened_ranges().is_empty());
    assert!(c.opened_ranges().is_empty(), "one standby at a time");
    Ok(())
}

/// One holder keeps failing and another refuses the pool's funding, so no
/// funding step can come: the standby serves the blob.
#[tokio::test(start_paused = true)]
async fn a_standby_serves_beside_a_dead_holder_and_an_unfunded_one() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let [la, lb, lc] = [(); 3].map(|()| Arc::new(PoolLedger::new(Cumulative::default())));
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, || anyhow::anyhow!("connection reset"))
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, || {
            anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded))
        })
        .paying(Arc::clone(&lb));
    let c = ScriptedSource::new(data.clone())?.paying(Arc::clone(&lc));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b, lb, 0xB2, None),
        candidate(c, lc, 0xC3, None),
    ])?;
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    let holders = vec![
        holder_of(&lanes, 0xA1)?,
        holder_of(&lanes, 0xB2)?,
        standby_of(&lanes, 0xC3)?,
    ];
    let (store, dir) = fresh_store(root, total);
    acquire_over(&store, &provider, holders, root, 4).await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(dir.path().join("b"))?, data);
    Ok(())
}

/// The only holder declines and the standby keeps failing: the give-up names
/// why the holder declined.
#[tokio::test(start_paused = true)]
async fn a_give_up_names_why_the_holder_declined() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let [la, lb] = [(); 2].map(|()| Arc::new(PoolLedger::new(Cumulative::default())));
    let a = ScriptedSource::new(data.clone())?
        .refusing_opens_from(0, declines)
        .paying(Arc::clone(&la));
    let b = ScriptedSource::new(data)?
        .refusing_opens_from(0, || anyhow::anyhow!("connection reset"))
        .paying(Arc::clone(&lb));
    let (root, total) = (a.root(), a.total_bytes());
    let lanes = StaticSources::new(vec![
        candidate(a, la, 0xA1, None),
        candidate(b, lb, 0xB2, None),
    ])?;
    let provider = Arriving::new(&lanes, Vec::new(), Vec::new());
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let (store, _dir) = fresh_store(root, total);
    let Err(err) = acquire_over(&store, &provider, holders, root, 4).await else {
        anyhow::bail!("no source serves");
    };
    assert!(err.downcast_ref::<crate::GaveUp>().is_some(), "{err:#}");
    assert!(format!("{err:#}").contains("BadSignature"), "{err:#}");
    Ok(())
}

/// Each discovery finds one node, at 21 under a limit of 20, and returns before
/// the other node it asked: that one stays silent for a second more.
#[derive(Default)]
struct SilentTail {
    discoveries: std::sync::atomic::AtomicU32,
    tail: std::sync::atomic::AtomicBool,
    unheard: std::sync::atomic::AtomicBool,
}

impl crate::SourceProvider for SilentTail {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        use std::sync::atomic::Ordering;
        self.discoveries.fetch_add(1, Ordering::SeqCst);
        self.tail.store(true, Ordering::SeqCst);
        self.unheard.store(false, Ordering::SeqCst);
        let found = crate::Holder {
            provider: Address::repeat_byte(0xA1),
            coverage: None,
            rank: 1.0,
            discovered_holder: true,
            role: crate::SourceRole::Node,
            over_limit: Some(crate::PriceAboveLimit {
                lowest_quote: 21,
                limit: 20,
            }),
        };
        Box::pin(async move { Ok(vec![found]) })
    }

    fn unheard(&self) -> bool {
        self.unheard.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn arrivals(&self) -> Option<crate::SourceStream<'_, crate::Holder>> {
        use std::sync::atomic::Ordering;
        self.tail
            .swap(false, Ordering::SeqCst)
            .then(|| {
                Box::pin(futures_util::stream::once(async {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    self.unheard.store(true, Ordering::SeqCst);
                }))
            })
            .map(|ended| -> crate::SourceStream<'_, crate::Holder> {
                use futures_util::StreamExt as _;
                Box::pin(ended.filter_map(|()| std::future::ready(None)))
            })
    }

    fn connect<'a>(
        &'a self,
        _holder: &'a crate::Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { anyhow::bail!("a source above the limit gets no lane") })
    }
}

/// A node that is silent after its round returned may sell within the limit: the
/// fetch looks once more before the price ends it.
#[tokio::test(start_paused = true)]
async fn a_silent_late_node_gets_the_fetch_one_more_look() -> anyhow::Result<()> {
    let provider = SilentTail::default();
    let source = ScriptedSource::new(blob(8 * MIB as usize))?;
    let (root, total) = (source.root(), source.total_bytes());
    let (store, _dir) = fresh_store(root, total);
    let fetch = acquire_over(&store, &provider, Vec::new(), root, 1);
    let err = tokio::time::timeout(Duration::from_mins(5), fetch)
        .await?
        .err()
        .ok_or_else(|| anyhow::anyhow!("nothing serves"))?;
    let price = err.downcast_ref::<crate::PriceAboveLimit>();
    assert!(price.is_some(), "{err:#}");
    let looks = provider
        .discoveries
        .load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(looks, 2);
    Ok(())
}
