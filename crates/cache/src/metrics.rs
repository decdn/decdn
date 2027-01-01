//! Cache-engine `OpenMetrics` metrics.
//!
//! Counters and gauges exposed under the `decdn_cache_*` family per ADR
//! `appendix-observability`. Two naming rules apply, and they differ by type:
//!
//! - **Counters** are exported with an `_total` suffix the encoder appends,
//!   even though the Rust struct fields here do not carry it — that's
//!   `iroh-metrics 1.0.1 encoding.rs:109` writing `_total` for every `Counter`.
//!   So the field `evictions` exports as `decdn_cache_evictions_total`.
//! - **Gauges** (`bytes`, `size_limit_bytes`, `pinned_count`, added with the
//!   #1173 eviction driver) get **no** suffix: the field `bytes` exports as
//!   `decdn_cache_bytes`.
//!
//! Never spell `_total` in a counter field name — it would export as
//! `..._total_total`.
//!
//! The `PromQL` fragments below use the exported names so operators can paste
//! them verbatim into a Prometheus query.
//!
//! Operators reason about cache health from four ratios:
//!
//! - **Hit rate** — `(decdn_serve_cache_hit_total +
//!   decdn_serve_cache_partial_hit_total) / (decdn_serve_cache_hit_total +
//!   decdn_serve_cache_partial_hit_total + decdn_serve_cache_miss_total)`.
//!   The node crate's serve path owns this family: the engine serves every
//!   blob by range through `export_bao_range_stream` and counts no hits.
//! - **Origin egress amplification** —
//!   `decdn_cache_pull_through_bytes_total / decdn_bytes_served_total`.
//!   Approaches — and on a pure pass-through stays just under — 1.0; trends
//!   toward 0 as cached content gets re-served. The denominator is the node
//!   crate's wire-write counter. The two
//!   terms count different byte populations, which is why the pass-through
//!   ceiling sits below 1.0 rather than on it: `pull_through_bytes` is raw
//!   origin content, while `bytes_served` is the bao wire form — content plus
//!   interleaved proof nodes (≈0.4%), over a range widened to enclosing
//!   16 KiB chunk-group boundaries. Read the ratio as a trend, not against an
//!   exact 1.0.
//! - **Origin retry health** —
//!   `rate(decdn_cache_origin_retry_exhausted_total)`. Sustained nonzero
//!   rate = user-visible origin failures the retry budget couldn't save
//!   (#285). It counts every retried origin read: the outboard and each
//!   range window.
//! - **GC reclaim ratio** —
//!   `rate(decdn_cache_gc_bytes_reclaimed_total) /
//!   rate(decdn_cache_pull_through_bytes_total)` over a recent
//!   observation window. `pull_through_bytes` counts every origin byte
//!   we receive, success or failure (#418), so this ratio approaches
//!   `1.0` in the hostile-origin amplification scenario where almost
//!   everything we pull is later reclaimed by GC. Healthy nodes sit
//!   near `0.0`. Use a window at least `2 * cache.gc_interval_sec`
//!   wide: byte attribution lags one sweep cycle (see
//!   `gc_bytes_reclaimed`). The counter reads low, so the ratio reads
//!   low by up to roughly the walk-to-mark window over
//!   `cache.gc_interval_sec`, as a fraction of its value.
//!
//! The cache crate owns this group rather than re-exporting node-side
//! state so the cache stays self-describing. Node wires `Arc<CacheMetrics>`
//! into its registry under the `decdn_cache` prefix.

use iroh_metrics::{Counter, Gauge, MetricsGroup};
use serde::{Deserialize, Serialize};

/// `OpenMetrics` counters and gauges for the cache engine. Register via
/// `Registry::register(Arc::clone(&cache_metrics) as Arc<dyn MetricsGroup>)`
/// (or under a sub-registry prefix); the same `Arc` is handed to
/// [`crate::CacheEngine::open_full`] so engine-side bumps land in the
/// same encoder output.
#[derive(Debug, Default, Serialize, Deserialize, MetricsGroup)]
#[metrics(name = "cache")]
pub struct CacheMetrics {
    /// Serve-miss fill claims NOT coalesced onto a live same-hash fill whose
    /// covered range overlaps the request, because the request starts ahead of
    /// that fill's paid frontier (#2062): attaching would park the request on a
    /// pull that advances only as the other client pays. Counted once per claim.
    /// The refused attach opens its own pull, and the part of the overlap not
    /// yet in the store when that pull starts is fetched twice — duplicate
    /// egress (own-origin S3, or upstream USDC on the peer tier) in exchange for
    /// liveness. An overlap already in the store is never fetched again.
    /// Emitted name: `decdn_cache_fill_not_coalesced_total`.
    /// Operator-actionable: a sustained rate means clients habitually resume
    /// ahead of what payers have cleared.
    pub fill_not_coalesced: Counter,
    /// Retried origin reads that gave up after exhausting `max_retries`
    /// (#285): an outboard read or a range-window read. Operator-actionable:
    /// any nonzero rate = user-visible origin failures the retry budget
    /// couldn't save.
    pub origin_retry_exhausted: Counter,
    /// Bytes fetched from origin during pull-through (#418). Counted
    /// the moment bytes are received from origin, regardless of whether
    /// they pass BLAKE3 verification or land in the store — origin
    /// egress is paid either way. On the range-pull path this includes each
    /// outboard the origin serves from behind a `.meta` header, wrong-length
    /// copies too; a
    /// cached outboard is not re-counted. Distinguishes 'serving from cache'
    /// vs. 'paying origin egress' when paired with the node's
    /// `decdn_bytes_served_total`: a ratio just under 1.0 means pure
    /// pass-through, and a ratio near 0 means the cache re-serves what it
    /// pulled (see the module docs for why the ceiling sits below 1.0).
    pub pull_through_bytes: Counter,
    /// iroh-blobs GC sweep cycles observed (#518). Bumped once per
    /// `add_protected` callback fire, after the pre-sweep snapshot
    /// succeeds. Iroh-blobs spawns the sweep loop internally when
    /// `cache.gc_interval_sec > 0`; the cb is our hook into each cycle.
    /// On-demand reclamation is tracked under #520.
    ///
    /// Operator-actionable: a flat-line at zero against a nonzero
    /// `cache.gc_interval_sec` means the periodic loop never spawned,
    /// or the snapshot has been failing on every cycle (the engine
    /// emits a `tracing::warn!` when that happens).
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically (`iroh-metrics` 1.0.1 `encoding.rs:109`), so the
    /// emitted name is `decdn_cache_gc_runs_total`.
    pub gc_runs: Counter,
    /// Bytes reclaimed by the iroh-blobs GC, attributed across cycles
    /// (#518). Computed as the pre-sweep blob-set diff between the
    /// previous cycle and the current cycle: a hash that is in the
    /// earlier snapshot and gone from the later one was deleted by a
    /// sweep between the two snapshots (the cache crate has no other
    /// public delete path).
    /// Sustained nonzero rate against zero `rate(pull_through_bytes)` is
    /// a red flag — either the pull path is failing to promote named
    /// tags on success, or a hostile origin is amplifying disk usage via
    /// repeated mid-stream errors.
    ///
    /// **Attribution lags one sweep cycle.** The first cycle records a
    /// baseline and bumps zero bytes; from cycle two onward the bump
    /// reflects the previous sweep's reclaim. For an alert window
    /// shorter than `2 * cache.gc_interval_sec` the reading will be
    /// noisy.
    ///
    /// **The counter reads low.** A deletion counts only when some
    /// snapshot held the blob. A blob that a pass's snapshot walk misses
    /// (created after the walk passed its place in the listing, or after
    /// the walk ended), and that loses its last tag before that pass's
    /// mark, is deleted by that sweep and appears in no snapshot. Its
    /// bytes are never counted. The window is the snapshot walk plus the
    /// gap to the mark phase, so it grows with store size. As a share of
    /// reclaim it is roughly that window over `cache.gc_interval_sec`, so
    /// a larger store or a shorter interval reads lower. The counter
    /// reads high only for a partial whose `observe()` fails with no
    /// earlier count, because the snapshot then records `status()`'s full
    /// size.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_gc_bytes_reclaimed_total`.
    pub gc_bytes_reclaimed: Counter,
    /// Best-effort named-tag deletions that failed (#860/#837). Bumped when
    /// `evict()` (DMCA/corruption takedown) cannot delete a blob's protecting
    /// named tag. Serving is unaffected — the logical-evicted set still blocks
    /// `has`/`refuses` — but the bytes stay GC-protected on disk because the
    /// tag survives, and nothing re-attempts the delete.
    ///
    /// Operator-actionable: any sustained nonzero rate means disk reclaim is
    /// stuck, a DMCA/compliance concern (the takedown stopped serving but did
    /// not reclaim the bytes).
    /// A persistently nonzero rate warrants investigating the iroh-blobs tag
    /// store (a wedged store actor, I/O errors); the engine also emits a
    /// `tracing::warn!` per failure.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_tag_drop_failures_total`.
    pub tag_drop_failures: Counter,

    /// Origin size probes that faulted during an origin rescan — a transport
    /// error, a permanent fault (an HTTP 403, a symlink escape), an open
    /// breaker or a `.meta` that does not parse or verify from one or more
    /// configured origins with none of them confirming the object, or the
    /// probe walk overrunning its ceiling — rather than answering "held" or
    /// "not held".
    ///
    /// Operator-actionable: a rescan resolves each candidate against the origin
    /// to decide what this node advertises, so a throttled origin read window
    /// during a rescan would otherwise shrink the announce set silently. A
    /// retry-eligible fault keeps whatever entry an earlier pass indexed, so a
    /// sustained nonzero rate means the node may still be advertising content
    /// the origin has since stopped holding — every request for it is then a
    /// refusal. A permanent fault (an HTTP 403, a symlink escape) reads the
    /// same on every pass, so it carries no earlier entry. A candidate first
    /// seen inside the fault window has no earlier entry and is simply absent
    /// until a later rescan resolves it. Each read runs once under its root's
    /// presence circuit breaker, which failed reads for client requests also
    /// count toward: the rescan does not retry it, and the next rescan reads
    /// it again. Correlate with the origin backend's own error rate.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_origin_probe_failures_total`.
    pub origin_probe_failures: Counter,

    /// Requests for an unseen hash that a remote origin root answered "not
    /// held" from its `.meta` listing, with no read of the hash's own `.meta`,
    /// because the root's budget for unseen hashes was spent. Counted once
    /// per root.
    ///
    /// A nonzero rate means requests for unseen hashes arrive faster than the
    /// budget, which a random-hash flood does. Content published after the
    /// listing reads as not held until the listing expires, one minute for
    /// each 1000 blobs of its shard, or up to 15 minutes while refreshes fail
    /// (`origin_presence_listing_failures`).
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_origin_presence_listed_absent_total`.
    pub origin_presence_listed_absent: Counter,

    /// Requests for an unseen hash that a remote origin root did not answer
    /// because the root's budget for unseen hashes was spent and no listing
    /// answered: an HTTP origin has none, the bucket refuses list requests, the
    /// shard is too long to list, or the listing had not finished when the
    /// walk's time ran out. A read cut short because the walk waited for a
    /// listing counts too. Counted once per root. The client sees `NotFound`
    /// unless another root or node serves the hash.
    ///
    /// The sibling of `origin_presence_listed_absent`, and the more severe of
    /// the two: the refused hash may be content the origin holds.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_origin_presence_budget_refusals_total`.
    pub origin_presence_budget_refusals: Counter,

    /// Reads of a hash the node holds or a listing names that a remote origin
    /// root refused because the root's budget for such hashes was spent.
    /// Counted once per root and walk, so a request that also needs an origin
    /// attestation can count more than once. A node still serves the hash from
    /// its store when it holds the requested span. Otherwise the client sees
    /// `NotFound` unless another root or node serves it.
    ///
    /// The sibling of `origin_presence_budget_refusals`. A nonzero rate means
    /// requests name real content faster than 2000 reads a second, so a flood
    /// of random hashes never raises it.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_origin_presence_known_budget_refusals_total`.
    pub origin_presence_known_budget_refusals: Counter,

    /// Listings of one `.decdn/{hh}/` shard of a remote origin root that
    /// failed or ran out of time. The node lists only once a root's
    /// budget for unseen hashes is spent, and tries a failed shard again after a
    /// minute. Until a listing succeeds, the shard answers from its last one
    /// for at most 15 minutes, and then refuses unseen hashes
    /// (`origin_presence_budget_refusals`). The throttled
    /// `origin .meta listing failed` warning names the cause.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_origin_presence_listing_failures_total`.
    pub origin_presence_listing_failures: Counter,

    /// Origins whose `enumerate` failed during a rescan, counted once per origin
    /// per rescan.
    ///
    /// The sibling of `origin_probe_failures` for the other leg of the same
    /// rescan, and the more severe of the two: a failed listing contributes no
    /// candidates at all, so every hash discoverable only through that origin
    /// leaves the announce set with no per-hash fault to carry a previous entry
    /// forward. Only the operator pins naming those hashes survive. Operator-
    /// actionable in the same way — correlate with the origin backend's error
    /// rate; a later successful rescan restores the listing.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_origin_enumerate_failures_total`.
    pub origin_enumerate_failures: Counter,
    /// Per-origin circuit-breaker trips from CLOSED/HALF-OPEN to OPEN
    /// (#963). Bumped once each time a breaker opens — on crossing the
    /// `failure_threshold` from CLOSED, or on a failed HALF-OPEN trial. Each
    /// origin has two breakers, one for the reads of a fill and one for
    /// presence reads, so one outage can count twice.
    /// Sustained nonzero rate against a configured origin means that
    /// origin is having a sustained outage and the cache is shedding the
    /// retry-backoff storm by fast-failing its misses.
    ///
    /// Operator-actionable: a breaker that keeps opening points at an
    /// unhealthy origin (or a backend the chain is masking). Pair with
    /// `circuit_breaker_short_circuits` to see how much retry-backoff
    /// work the breaker saved while open.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it
    /// automatically, so the emitted name is
    /// `decdn_cache_circuit_breaker_trips_total`.
    pub circuit_breaker_trips: Counter,
    /// Per-origin circuit-breaker recoveries from HALF-OPEN to CLOSED
    /// (#963). Bumped once each time a half-open trial succeeds and the
    /// breaker closes. A trip followed by a recovery is the healthy
    /// outage→recovery cycle; trips without matching recoveries means an
    /// origin that keeps failing its half-open probes.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_circuit_breaker_recoveries_total`.
    pub circuit_breaker_recoveries: Counter,
    /// Origin reads fast-failed by an OPEN circuit-breaker before the
    /// retry/backoff loop ran (#963): a node-to-node `pull_through` fetch, a
    /// `.meta` header read, an outboard read or a range-window read. Each
    /// bump is one read that would
    /// otherwise have incurred up to the full
    /// `max_retries`-worth of exponential backoff against a dead origin;
    /// the breaker shed that cost. The whole point of the feature is to
    /// drive this counter up during an outage so the retry-exhaustion
    /// and origin-egress counters stay flat.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_circuit_breaker_short_circuits_total`.
    pub circuit_breaker_short_circuits: Counter,
    // ---- Cache-health / eviction observability (#1173, ADR 040) ----
    /// Current on-disk cache footprint in bytes (`decdn_cache_bytes`).
    /// Set by the eviction driver each sweep from
    /// [`crate::CacheEngine::total_bytes`]. Pairs with `size_limit_bytes`
    /// for a saturation ratio; when it approaches `size_limit_bytes` the
    /// cache is at its high-water mark and the driver is actively evicting.
    pub bytes: Gauge,
    /// Effective cache ceiling in bytes (`decdn_cache_size_limit_bytes`) — the
    /// denominator of the saturation ratio against `bytes`. The eviction driver
    /// sets it every tick: `cache.cache_size_mb × 1 048 576`, clamped down so the
    /// cache never grows into the last `cache.disk_headroom_mb` of free disk on
    /// the volume, and never into the last
    /// [`LOW_DISK_FLOOR_BYTES`](crate::LOW_DISK_FLOOR_BYTES) (#1930). It therefore moves with real free space, and reads
    /// below the configured budget whenever the disk clamp is the binding
    /// ceiling.
    pub size_limit_bytes: Gauge,
    /// Size of the operator-pinned set (`decdn_cache_pinned_count`). Set by
    /// the eviction driver each sweep from
    /// [`crate::CacheEngine::pinned_snapshot`]. Pinned hashes are LRU-exempt,
    /// so a pinned set approaching the cache size is a starvation risk.
    pub pinned_count: Gauge,
    /// LRU eviction victims actually released under cache-size pressure
    /// (`decdn_cache_evictions_total`). Bumped once per hash for which
    /// [`crate::CacheEngine::release_for_eviction`] reported a real release
    /// (`Ok(n > 0)`); a pinned refusal or an untagged blob returns `Ok(0)` and
    /// is deliberately **not** counted, so this measures releases rather than
    /// attempts. LRU pressure only — operator takedowns are counted separately
    /// by `evicted_operator`.
    ///
    /// A released blob keeps serving until the iroh-blobs GC reclaims it, and a
    /// serve re-inserts its access-time entry, so the same hash can legitimately
    /// be re-selected and re-released across ticks.
    ///
    /// Field name omits `_total`: the `OpenMetrics` encoder appends it, so
    /// the emitted name is `decdn_cache_evictions_total`.
    pub evictions: Counter,
    /// Bytes released by the eviction driver (`decdn_cache_evictions_bytes_total`),
    /// summed from the per-hash sizes of successful releases. These are bytes
    /// made *GC-eligible*, not yet reclaimed — pair with `bytes` to see reclaim
    /// actually landing.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_evictions_bytes_total`.
    pub evictions_bytes: Counter,
    /// Eviction passes that made no progress while still over
    /// `eviction_target_pct` (`decdn_cache_evictions_starved_total`). Two
    /// causes, both operator-actionable but with *different* remedies:
    ///
    /// - [`crate::CacheEngine::eviction_candidates`] returned empty. That set is
    ///   filtered on pinned + in-use, so the remedy is to raise
    ///   `cache.cache_size_mb` or trim the pinned set.
    ///   The set is also short when the open-time store walk failed
    ///   ([`Self::recency_seed_failures`]): blobs from before the restart are
    ///   not candidates until accessed. There the remedy is to restart once the
    ///   store is healthy.
    /// - The pass had candidates but released none (all pinned, untagged, or
    ///   erroring).
    ///
    /// A sustained nonzero rate with `bytes ≈ size_limit_bytes` is the alarm.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_evictions_starved_total`.
    pub evictions_starved: Counter,
    /// Cache-size measurement failures in the eviction driver
    /// (`decdn_cache_size_measure_failures_total`) — a failed `total_bytes()` or
    /// `size_snapshot()` store walk. Operator-actionable: while nonzero, the
    /// `bytes` gauge is **stale** (the driver returns before refreshing it) and
    /// the ceiling is not being enforced, so a saturation dashboard reading off
    /// `bytes` alone will look healthy while the cache grows. A store that also
    /// answers no other request ends the driver, and the process stops.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_size_measure_failures_total`.
    pub size_measure_failures: Counter,
    /// Failed store walks while seeding eviction recency at cache open
    /// (`decdn_cache_recency_seed_failures_total`). Open still succeeds, but
    /// until the next restart blobs from before the restart are not eviction
    /// candidates until accessed. Over the size limit the driver then releases
    /// only blobs accessed since open, or starves (`evictions_starved`) if
    /// there are none. Nonzero is the alarm; restart once the store is healthy.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_recency_seed_failures_total`.
    pub recency_seed_failures: Counter,
    /// Size lookups that the local store could not prove and that every
    /// origin root answered with no `.meta`
    /// (`decdn_cache_size_proof_origin_missing_total`). The node states no
    /// size for such a blob and does not serve it from its origin. A nonzero
    /// rate for content the origin holds means its objects lack the `.meta`
    /// `decdn origin index` writes. Each lookup counts, including one the
    /// presence memo answers, and so does each listed `.meta` an origin
    /// rescan finds gone when it reads it.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_size_proof_origin_missing_total`.
    pub size_proof_origin_missing: Counter,
    /// Partial blobs whose `observe()` failed during a cache-size walk
    /// (`decdn_cache_partial_size_observe_failures_total`). The walk counts
    /// such a blob at its last known present bytes, else at `status()`'s size,
    /// and keeps going, so `bytes` stays fresh but can be off for that blob.
    /// The walk retries a failed blob once per partial-size TTL, so a store
    /// entry that stays broken ticks this steadily. The `warn!` beside each
    /// tick names the hash.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_partial_size_observe_failures_total`.
    pub partial_size_observe_failures: Counter,
    /// Hashes removed via the durable operator-evict path
    /// (`decdn_cache_evicted_operator_total`) — `decdn node evict` / DMCA
    /// takedown. Bumped once per takedown that actually stopped serving: an
    /// idempotent repeat-evict short-circuits on the already-evicted check and
    /// returns `Ok(())` without bumping, so this counts distinct hashes, not
    /// calls. Distinct from `evictions` (LRU pressure): this is a permanent,
    /// `evicted.log`-backed removal, not cache-size management.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_evicted_operator_total`.
    pub evicted_operator: Counter,
    /// Held hashes quarantined because a serve export failed bao validation
    /// against the content root: the stored bytes or outboard diverged after
    /// admission. Bumped once per quarantine, not once per failed serve. The
    /// node stops serving and announcing the hash from the moment it is
    /// quarantined. Distinct from `evicted_operator`: a quarantine is not durable, it
    /// releases the entry to GC, and the hash is re-acquirable once the sweep
    /// reclaims it.
    ///
    /// Operator-actionable: a nonzero rate means disk rot or tampering under
    /// the cache directory. Check the disk, and confirm that GC is enabled so
    /// the corrupt entries are reclaimed.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_held_corruption_quarantined_total`.
    pub held_corruption_quarantined: Counter,
    /// Origin reads on the range-pull path (an outboard fetch or one data
    /// window) that ran past their time budget (ADR 037). The budget is
    /// `cache.node_pull_stall_window_sec` plus the read size at
    /// `cache.node_pull_min_throughput_bps`. Each timeout is also an origin
    /// transport fault, so it advances the origin chain or fails the fill.
    ///
    /// Operator-actionable: a nonzero rate means an origin that stalls or
    /// sustains less than the throughput floor. Check the origin, or lower
    /// the floor for a slow origin.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_origin_range_timeouts_total`.
    pub origin_range_timeouts: Counter,
    /// Ranged origin reads (the outboard or a data window) that faulted after
    /// a `.meta` header proved the blob present: an outboard cut short, a root
    /// with no source left, a source that changed after `decdn origin index`
    /// ran, an origin that ignores `Range`, a window that fails verification,
    /// or a read that failed past its retries or budget.
    /// Each one memoises an origin fault for the root and the hash, so the
    /// next open does not serve it from that root until the fault TTL
    /// expires.
    ///
    /// Operator-actionable: a nonzero rate means a broken origin publish (run
    /// `decdn origin index` for the object) or an origin that fails ranged
    /// reads. A store or process fault on the same serve does not count here.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_origin_range_faults_total`.
    pub origin_range_faults: Counter,
    /// Own-origin range draws that found the engine-wide pool of
    /// `MAX_CONCURRENT_RANGE_PULLS` permits full and waited for one. Every
    /// draw of every fill shares the pool, and a hung origin holds a permit
    /// for a whole draw, so a starved fill shows here and not only as a client
    /// stall. A wait past `RANGE_PULL_PERMIT_WARN_AFTER` (10 s) also logs a
    /// warning.
    ///
    /// Operator-actionable: a sustained rate means more concurrent own-origin
    /// fills than the pool serves, or an origin slow enough to hold permits.
    /// Check `origin_range_timeouts` and the origin's latency.
    ///
    /// Field name omits `_total`: the emitted name is
    /// `decdn_cache_range_pull_permit_waits_total`.
    pub range_pull_permit_waits: Counter,
}
