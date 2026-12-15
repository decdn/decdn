# ADR 040: Pluggable Cache Admission and Eviction Policies

**Status:** Accepted

## Context

A node's local blob cache decides two things: which pulled content it keeps
(admission) and which cached content it drops under size pressure (eviction).
The protocol does not mandate a specific policy. Two nodes with different
policies still interoperate: policy is a node-local implementation choice, not
a wire concern.

Admission and eviction are pluggable behind trait boundaries in the cache
crate. The node's wiring layer selects the concrete implementations. The cache
engine holds no policy semantics itself.

Ingest stays bounded to paid demand: a node ingests content only behind a
live, paying client. Admission policy narrows what a node keeps after ingest;
it never widens what a node pulls.

## Decision

### Signals in, decisions at the sweep

The engine emits signals to the policy layer in real time and exposes generic
store primitives. The policies own every semantic. The engine holds no
segment meaning, reads no frequency estimate, and runs no promotion logic.

The contract has three parts:

- **Admission** acts instantly. At store time the engine asks the admission
  policy for a target segment (probation or main) and tags the blob. This is
  the only real-time policy action that changes the store.
- **Eviction** buffers signals and decides once, at the sweep. Its plan lists
  the whole blobs to evict and the blobs to move to another segment. The
  eviction driver applies the plan through generic engine primitives and
  enforces nothing itself. No segment tag moves between sweeps, other than
  the admission-time tag.
- **The segment** is an opaque label to the engine. Only the policies
  interpret it.

Three boundary rules keep the split clean:

- The engine owns every safety exemption: operator pins, the open-stream
  pin, and the deny/takedown set. Eviction candidates arrive to the policy
  without pinned or in-use hashes. A deny-listed hash stays a candidate, even
  when it is operator-pinned: deny wins over pin. An in-use hash stays out,
  even when it is deny-listed. The engine refuses to release a pinned hash that is not
  deny-listed, whatever a plan says.
- The engine owns the store and reclaim path. It exposes generic segment
  primitives and assigns them no meaning of its own; it stores the label
  admission chose and moves it when a plan says to. Policies hold no store
  handles.
- The two selectors are chosen independently, but `tinylfu` admission depends
  on `tinylfu` eviction. Promotion out of probation and the probation cap both
  live in the `tinylfu` eviction plan; `lru` eviction ignores segment membership and
  never promotes. So `tinylfu` admission paired with `lru` eviction sets
  probation labels that are never promoted or capped — the node logs a warning
  at bring-up for this inert combination. `lru` eviction with `always` admission
  is the fully independent, supported default pairing.

Reclaim is whole-blob only. See [§ Whole-blob reclaim](#whole-blob-reclaim-range-eviction-is-upstream-gated).

### The hit signal and its shared estimator

The frequency estimator is the hit-signal sink. It observes a hash and
estimates its frequency. Every path that serves bytes to a client emits exactly
one sighting per served request. A multi-range serve is still one sighting.
The fill paths only record recency, so a miss that fills and then serves
counts as one sighting, not two. The engine never reads the estimate; reading
it is a policy act.

This section is the canonical home of the shared estimator. The node builds
one estimator when either selector names `tinylfu`, and also when
`cache.serve_economics.policy` is `margin`, the default
([ADR 041 § The buy ceiling](041-refuse-to-serve.md#the-buy-ceiling)). Every
reader gets the same instance: admission's instant segment choice, eviction's
sweep-time ranking and promotion, and the buy ceiling's heat input all read one
frequency signal. A default node therefore runs a live sketch.

The shipped estimator is W-TinyLFU, implemented in-tree with no external
dependency: a count-min sketch that ages by halving its counters, sized to a
fixed in-process memory budget (`sketch_bytes`). It is not durable. State is
lost on restart. `lru` recency is not durable either. At open, the engine
gives every blob that its store walk finds one shared recency. That recency is
older than any access after open.

The sketch keys on the content hash. Cache keys are already BLAKE3 hashes, so
the sketch derives its row indices from disjoint slices of the 32-byte key
and needs no separate hash functions. The estimator omits the classic
doorkeeper bloom filter: a doorkeeper exists to keep one-hit-wonders out of
the sketch, and the probationary segment (see below) already serves that
role. Frequency tracking stays whole-blob; the sketch keys on hash, not on
byte range. The sketch is sharded for concurrency, and all shards age on one
node-wide clock, so every estimate is on one scale.

### Probationary admission (mechanism C)

First sighting of a cache miss admits to the probationary segment. The engine
calls `set_segment(hash, Probation)`. Stream-while-store is unchanged: the
same pull that fills a waiting client also fills the cache. The default
`AlwaysAdmit` policy always returns `Main`; probation stays inert unless the
`tinylfu` admission selector is active.

The miss is the admission trigger. There is no separate on-miss signal; the
engine calls `admit` only on a miss-fill, so the call itself is the miss
handler. A missed blob still accumulates frequency, because every miss is
paired with the serve that fills it, and that serve emits the one sighting; so
a repeatedly-missed-and-served blob eventually admits straight to `Main`.

**Ordering invariant.** On a miss-fill, the engine reads the frequency
estimate for the admission decision before the paired serve emits that
request's own `observe`. The fill path never emits the signal itself, and the
serve chokepoint emits it only after the fill completes, so the admission read
always precedes the request's own sighting. A first-ever request therefore
sees an estimate of zero and admits to `Probation`; a request is never
evidence for its own promotion. `promotion_threshold = N` means "admit to
`Main` after N prior sightings," not "after N total sightings including this
one." Emitting the sighting from the fill path, ahead of the admission read,
would send every one-hit-wonder straight to `Main` at `threshold = 1`,
defeating admission.

Promotion happens at the sweep, decided by the policy. The engine does not
promote and does not read the estimator directly. On each sweep, the eviction
plan lists the probationary members whose buffered frequency has reached
`promotion_threshold`, and the driver retags each one `Main`. Promotion matters only under cap pressure — a hot
probationary blob otherwise ranks high and is never evicted — so deciding it
at sweep time, rather than per-serve, is sufficient and avoids retag churn.
No tag moves between sweeps.

The probationary cap lives in the policy, not the driver. The `tinylfu`
eviction policy holds `probation_target_pct` and enforces it in its plan,
from segment membership and blob sizes. It evicts the least-frequent
probationary members first, so a scan of cold one-hit-wonders cannot push the
hot working set out of `Main`. The driver only supplies context and executes
the plan; the engine only measures segment sizes.

### Whole-blob reclaim; range eviction is upstream-gated

Shipped reclaim removes whole blobs, through the existing tag-drop-then-GC
path. `iroh-blobs` exposes no range-removal or partial-truncation primitive:
it offers `import_bao` to add ranges, `export_ranges` and `observe` to read
them, and a whole-hash `delete`. Reclaim granularity is therefore the whole
hash.

Partial blobs already occupy only their present ranges on disk, at
chunk-group granularity, because the store writes at offsets and persists
only present ranges. Punching holes in a partial blob outside the store's
own bookkeeping would desynchronize its bitfield and break verification, so
a node cannot reclaim ranges behind the store's back.

Range reclaim needs an upstream `iroh-blobs` primitive that atomically forgets
a byte range across the bitfield, outboard, and data file. It is outside this
ADR.

### Configuration surface

```toml
[cache]
cache_size_mb    = 102400       # UPPER bound on the ceiling; free disk clamps it down (see § Free-disk-aware ceiling)
disk_headroom_mb = 8192         # free disk kept on the cache_dir volume (default 8 GiB); 0 opts out
admission_policy = "always"     # "always" | "tinylfu"   (default "always")
eviction_policy  = "lru"        # "lru"    | "tinylfu"   (default "lru")

[cache.tinylfu]                 # sketch_bytes is live on a default node; see below
sketch_bytes         = 262144   # minimum 16384
promotion_threshold  = 2
probation_target_pct = 10
aging_halflife_sec   = 600
```

`node` owns the name-to-implementation mapping and validates the selectors.
`cache` exports the traits and implementations and makes no selection
itself. An unknown selector name is a config error at load; there is no
silent fallback. `promotion_threshold` and `probation_target_pct` resolve but
stay unused when neither selector names `tinylfu`.

`sketch_bytes` sizes the shared estimator, which a default node builds
([§ The hit signal and its shared estimator](#the-hit-signal-and-its-shared-estimator)).
Its floor holds the sketch's over-report rate low. The default holds it below
1 percent for about 25000 live blobs, and a node that holds more blobs needs a
proportionally wider sketch.

The node validates every one of these parameters whether or not a selector
names `tinylfu`. It rejects an out-of-range value at load and never clamps it,
because a clamp hides the mistake.

Cache policy is node-local. A node's disk is its own resource. Policy
selection is operator configuration, not a governance or consensus
parameter. This is a deliberate exception to deCDN's default instinct of
making economic parameters governance-tunable: cache policy carries no
economic weight and has no cross-node interoperability requirement.

The defaults, `always` admission and `lru` eviction, give recency-only
behavior. Adopting `tinylfu` is an explicit operator
opt-in.

### Free-disk-aware ceiling

`cache_size_mb` is an upper bound, not the ceiling. The eviction driver clamps
it down each tick to keep `disk_headroom_mb` of the `cache_dir` volume free. It
defends that margin against every process on the volume, not only this cache.

The driver probes free disk once per tick with one `statvfs` call, beside the
store walk it already runs. It then recomputes the effective ceiling:

```
effective_cap = min(cache_size_mb, footprint + max(0, free_disk - disk_headroom_mb))
```

The cache may grow into whatever is free beyond the headroom. Below the
headroom the ceiling collapses to the current footprint, so the driver evicts to
claw disk back. The high-water and target percentages apply to this dynamic
ceiling, so the sweep tracks real free space rather than a static number.

The clamp is continuous, so a node with a large `cache_size_mb` sizes itself to
its volume. An operator drops the same config onto any machine and the cache
fills the disk down to the headroom, whatever the disk holds.

A `statvfs` failure disables the clamp for that tick. The configured
`cache_size_mb` binds, and the driver never evicts blind on a probe error. The
driver logs the clamp transition and the probe-failure transition once each, not
every tick.

`disk_headroom_mb` defaults to 8192 (8 GiB). `0` opts out, leaving only
`cache_size_mb`. Because reclaim is soft (tag-drop then GC), the driver defends
the margin reactively, so a headroom smaller than one GC interval's writes can
be crossed briefly under a heavy write burst. `decdn node doctor` reads the same
free-disk helper to flag a budget or headroom that does not fit the volume
before boot.

### Pinning, durable operator-evict, and the open-stream pin stay engine-enforced

Three exemption layers sit above every admission and eviction policy, and the
cache engine enforces all three regardless of the active policy.

**Operator pinning overrides eviction.** A pinned hash never appears among
eviction candidates. The pin set reloads atomically on `SIGHUP`. Pinning does
not affect segment membership or frequency tracking; an unpinned hash
re-enters the eviction pool at whatever segment and frequency it already
carries.

**A pin keeps bytes, not serve rights.** The node serves a pinned hash only
while it holds a live origin attestation for it, the same rule as for every
other hash ([ADR 005 § Serving rule](005-protocol.md#serving-rule)). A pinned
hash without one stays resident and gets `Declined`. The node serves it again
once a refresh finds a live attestation
([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)).

**Durable operator-evict is orthogonal to eviction policy.**
Operator evict (`decdn node evict`) is the operator takedown path. It records the
hash in a durable, `fsync`-backed log and makes the engine treat the hash as
absent for every subsequent lookup, independent of any cache-pressure
eviction. Disk reclaim for an evicted hash follows on the next GC sweep, when
periodic GC is enabled and the protecting tag deletion succeeds. Pinning
protects a hash against eviction-policy pressure but not against operator
evict: a durable operator directive always wins.

**A serve that detects stored corruption quarantines the hash.** Every serve
export verifies the held chunk groups against the content root. A mismatch
over held bytes quarantines the hash in memory: the node stops serving,
announcing and re-acquiring it, answers `Declined`, and drops its protecting
tags (a pin included), so GC reclaims it and a later pull-through admits a
verified copy. Operator evict is not the recovery path, because a durable
takedown withholds legitimate content permanently.

**The open-stream pin composes above policy.** A node pins the blob of each
admitted `cdn/client/v1` stream from its first voucher to its end, per [ADR
005 § Unpaid streams](005-protocol.md#unpaid-streams). An in-use hash is
exempt from cache-pressure eviction regardless of segment or frequency, even
when it is deny-listed. Operator evict still removes it. An unpaid open
pins nothing, so unpaid opens cannot hold blobs against eviction.

Reputation does not factor into admission or eviction. The unified
reputation score governs peer *selection*
([ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh),
[ADR 008](008-reputation.md#adr-008-reputation-system)), not local cache
retention.

## Consequences

### Positive

- New admission and eviction policies plug in without touching the cache
  engine.
- Policies are pure functions over their context structs, so they are
  unit-testable without a live store.
- W-TinyLFU raises hit rate under a fixed disk budget and resists scan-driven
  eviction of the hot working set.
- The probationary segment bounds one-hit-wonder disk usage to a fixed
  budget.
- Safety invariants — pins, the open-stream pin, and the deny set — stay
  engine-enforced across every policy combination.
- The default configuration preserves `lru`/`always` recency-only behavior
  exactly; adopting the new policies is opt-in.

### Negative

- Range-aware eviction is not achievable until an upstream `iroh-blobs`
  range-forget primitive exists. Whole-blob reclaim ships in its place.
- W-TinyLFU state is not durable. After a restart, eviction cannot tell hot
  blobs from cold blobs among those that traffic has not touched again. Both
  policies release those blobs largest first.
- Probationary admission still writes first-hit bytes; it is not a
  pass-through. Write amplification stays bounded by paid demand.

### Known limitations carried forward

- A `gc_interval_sec` of zero disables periodic GC, so the size ceiling is
  unenforceable and the boot path only warns.
- The write path applies no disk-full backpressure. Footprint overshoot is
  bounded only by the reactive eviction driver and the per-blob
  `max_blob_size` limit. The free-disk-aware ceiling defends `disk_headroom_mb`
  of the volume, but reactively: soft-evict plus GC lag means a heavy write
  burst can cross the margin briefly before the driver claws it back.
- Segment membership lives in memory only. A restart loses it, so every
  cached blob is `Main` after a restart. Only fill admission assigns a
  segment, so a blob that a restart reset stays `Main` until it is evicted.
  Traffic rebuilds the frequency estimator's signal, but not the segment.

## Acceptance Criteria

1. Admission, eviction and the frequency estimator are pluggable policies.
   The engine contains no inline policy-decision logic.
2. The `lru` and `always` defaults give recency-only behavior.
3. `tinylfu` eviction and probationary admission are available behind
   `cache.eviction_policy` and `cache.admission_policy`; both default off.
4. When the node builds the frequency estimator, one shared instance feeds
   every reader: admission, eviction and the buy ceiling.
5. Probationary footprint is capped by `probation_target_pct`. Promotion
   happens on a member's `promotion_threshold`-th sighting. The hot working
   set survives a cold scan.
6. Shipped policies emit only whole-blob eviction targets. Range reclaim is
   documented as blocked on an upstream `iroh-blobs` primitive.
7. Pinned and in-use hashes are never evicted by cache pressure, regardless of
   the active policy. A deny-listed hash is always evictable, even when it is
   pinned. An in-use hash is the one exception: it stays out of cache-pressure
   eviction while a stream on it is open, and operator evict reclaims a
   denied hash regardless.
   The engine enforces these rules independent of any plan.
8. An unknown policy name is a config error at load, with no silent
   fallback.
