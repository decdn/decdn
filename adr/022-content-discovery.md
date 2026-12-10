# ADR 022 — Content Discovery at Scale

**Status:** Proposed
**Date:** 2026-04-08

## Context

Content discovery answers: "which nodes currently hold blob H, and which byte ranges of it?" The answer drives both client→node delivery (client picks a node to stream from) and node→node pull-through (a node with a cache miss finds a provider to pull from). A holder that has only some ranges is serving supply too — disjoint ranges compose a blob from several partial holders — so discovery carries a coarse coverage bitmap, not a possession bool alone.

A **Kademlia-based content DHT** has the right properties for an incentive-driven CDN:

- Nodes publish `(hash → NodeId, coverage)` records **once they hold at least one verified 64 MiB block of a blob** — a voluntary, self-interested advertisement to attract paying clients. No economic incentive exists to publish records for blobs you don't hold (false records attract discovery opens that reveal the lie, degrading reputation and earnings).
- Every record carries an **origin attestation**: a seated origin's signed, expiring statement that it serves the hash in a namespace. Content enters the network only through an origin that governance vetted, and every cached copy traces back to that origin. A node serves a hash only while it holds a live attestation for it.
- **O(log N) lookup** — a querying node contacts ~5 peers to find providers at 1,000 nodes.
- **O(log N) publish cost** — a STORE record is pushed to only the K nodes closest to the hash in keyspace. No global broadcast.
- **A discovery open confirms each candidate** — DHT lookup narrows the candidate set; a voucher-less `cdn/client/v1` discovery open confirms live availability and measures latency before any delivery commitment ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)).

The DHT defined here is a separate content DHT scoped to the registered node set, operating over the `cdn/dht/v1` ALPN on iroh QUIC. It is distinct from iroh's built-in `DhtDiscovery` (mainline BitTorrent DHT via pkarr), which resolves `NodeId → address` on the public internet.

## Decision

`cdn/dht/v1` is the **primary content discovery mechanism**. The DHT bootstraps from `OperatorRegistry.getRegisteredNodes()`. A freshly started node's first peers are the participating operators in the on-chain registry, and they take part in DHT lookups at once, so there is no separate bootstrap window during which DHT cannot resolve. When a DHT lookup returns no providers, or its providers do not cover every block of the blob, the on-chain origin directory is the deterministic last-resort fallback.

### `cdn/dht/v1` Protocol

#### ALPN and Transport

All DHT messages use the ALPN `cdn/dht/v1` over iroh QUIC. Each request is one bidirectional stream: the requester opens a stream, writes one request, and reads one response. A requester keeps one connection per peer and opens each request as a new stream on it. A receiver closes a connection that carries no stream for 5 seconds before its first request, or for 30 seconds after a request. Between requests, the connection waits in the receiver's idle pool. It holds an idle slot, not a work slot ([ADR 013 § Wire Framing](013-schema-evolution.md#wire-framing)). When the idle pool is full, the receiver closes the connection after the requester acknowledges the response, or after 3 seconds. When the receiver sent no response, it closes the connection at once. A receiver also closes a connection that reaches 256 requests or 5 minutes of age. A requester whose kept connection is closed when it calls dials the peer once more and retries that call. The same iroh endpoint serving `cdn/client/v1` handles DHT connections.

#### Message Types

```rust
/// Top-level DHT protocol enum (one variant per request/response pair)
enum DhtMessage {
    FindValue(FindValueRequest),
    FindValueResponse(FindValueResponse),
    Store(StoreRequest),
    StoreAck(StoreAck),
    BatchStore(BatchStoreRequest),
    BatchStoreAck(BatchStoreAck),
    FindNode(FindNodeRequest),
    FindNodeResponse(FindNodeResponse),
}

/// Query for providers of a specific content hash
struct FindValueRequest {
    hash: Hash,           // BLAKE3 content hash being sought
    requester: NodeId,    // caller's NodeId (for routing table update)
}

/// A coarse map of which DISCOVERY_BLOCK_BYTES (64 MiB) blocks of a blob the
/// sender will serve. Bit `i` set ⇒ the sender serves block `i` = bytes
/// `[i·64MiB, min((i+1)·64MiB, total))`: either a cached, root-verified block,
/// or — when the sender is an origin-serve-capable source for `H` — any block,
/// which it warms and verifies against `H` on delivery. An origin knows the
/// total size (it read it to answer at all), so it sets every bit. The
/// granularity is decoupled from the 16 KiB bao verification granularity:
/// coarse enough to keep records and response frames small, fine enough to expose
/// genuine disjointness between holders. An empty bitmap means the sender
/// serves no full block (a sub-block, non-origin fragment reports empty and is
/// not advertised), or that the blob has no block at all (the empty blob);
/// an all-ones bitmap means a full holder or an origin.
struct Coverage {
    blocks: Vec<u8>,         // bit-packed, little-endian block index
}

/// A seated origin's signed statement that it serves a hash in a namespace
/// for a bounded time. The record supplies `hash`, so it is not stored.
/// See § Origin Attestation.
struct OriginAttestation {
    namespace_id: [u8; 32],  // big-endian uint256; never 0
    timestamp_us: u64,       // the origin's clock when it signed
    ttl_sec: u32,            // lifetime from timestamp_us, in [3,600, 86,400]
    sig: Vec<u8>,            // 65-byte EIP-712 OriginAttestation signature
}

/// A provider record: a holder, the ranges it can serve from cache, and the
/// origin attestation for the hash.
struct Provider {
    node: NodeId,
    coverage: Coverage,      // may be partial; empty is never published
    attestation: OriginAttestation,
}

/// Response: known providers and/or closer nodes to continue the lookup
struct FindValueResponse {
    hash: Hash,
    providers: Vec<Provider>,  // holders and their coverage (may be empty)
    closer_nodes: Vec<NodeId>, // K closest nodes to hash in responder's table
}

/// Publish a content record: "I hold these ranges of this hash"
struct StoreRequest {
    hash: Hash,
    holder: NodeId,          // the node claiming to hold this hash
    coverage: Coverage,      // the blocks it has verified; non-empty
    attestation: OriginAttestation,
}

struct StoreAck {
    hash: Hash,
    accepted: bool,
}

/// Batched publication: many hashes from one holder to one receiver in a single RPC.
/// Part of cdn/dht/v1; carries bootstrap and dense re-publish. See § DHT Bandwidth Analysis.
struct BatchStoreRequest {
    entries: Vec<(Hash, Coverage, OriginAttestation)>, // ≤192 entries; one holder, many hashes
    holder: NodeId,          // single holder; checked once vs authenticated QUIC NodeId
}

struct BatchStoreAck {
    results: Vec<bool>,          // per-hash outcome (accepted/rejected) in request order
}

/// Standard Kademlia node lookup — used during routing table bootstrap
struct FindNodeRequest {
    target: NodeId,
    requester: NodeId,
}

struct FindNodeResponse {
    target: NodeId,
    closer_nodes: Vec<NodeId>,
}
```

#### Routing Table

Each node maintains a Kademlia routing table: **k-buckets** partitioned by XOR distance from the node's own `NodeId` in 256-bit keyspace. NodeIds are already 32-byte ed25519 public keys — no separate DHT key needed.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| k (bucket size) | 20 | Standard Kademlia; tolerates churn |
| α (concurrency) | 3 | Parallel lookup RPCs |
| Bucket refresh interval | 1 hour | Keeps routing table fresh |
| Routing table storage | In-memory | Rebuilt via bootstrap on restart |

The routing table holds participating peers only. A node adds a peer to its table only when at least one address that claims the peer's NodeId participates in the current epoch: `OperatorRegistry.isParticipating(operator, epoch)` ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)). This applies to a peer that sends the node a request, to a peer that a `closer_nodes` answer names, and to a bootstrap seed. A NodeId costs nothing, so a table that admitted any peer would let a stream of fresh ids push out every participating entry. A peer can stop participating after it enters the table, through a lapse or an exit. The node does not name such a peer in its `closer_nodes` answers, does not seed a lookup from it and does not publish a record to it. When a bucket is full, the node removes the least recently seen entry that no longer participates or that its lookups skip (see below). If there is no such entry, it removes the least recently seen entry. The node does not ping an entry before it removes it: only a participating peer can enter, so each new entry that pushes one out costs its operator at least one epoch of burn.

**Participation per epoch.** Participation changes only at an epoch boundary, because each epoch's charge is made at its start ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). The node's registry projection reads the participating set again at each epoch boundary. It follows `NodeIdBound(operator, nodeId, boundEpoch)`, so the set holds each participating operator's current NodeId claim. Several operators can claim one NodeId ([ADR 003 § NodeId Claims](003-payments.md#nodeid-claims)). The set holds that NodeId while at least one of its claimants participates. A rebind removes the old NodeId from the set unless another participating operator still claims it. An origin is registered and never participates, so it holds no routing-table slot and is not a STORE receiver ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)).

**Node admission policy.** The projection also keeps each operator's `participatingSince` and the bind epoch of its current NodeId (`nodeIdBoundEpoch`, [ADR 042 § NodeId bind epoch](042-participation-and-capacity-burn.md#nodeid-bind-epoch)). A node may use them in its own admission policy. For example, it may wait some epochs before it admits a newly bound NodeId to its routing table, which makes it harder to place NodeIds close to a known hash. The protocol requires no wait.

A participating peer can be offline. The registry seeds every participating peer into every routing table, and participation does not say whether the node behind it answers. A node bounds the dial of each lookup RPC separately from the RPC itself, and the dial budget is shorter than the lookup's round timeout, so a peer that never answers its handshake costs a lookup one dial budget, not a round. The node then marks that peer in its routing table and its own lookups skip the peer for a cooldown. A lookup seeds itself from the nearest peers that are not skipped, and it does not follow a `closer_nodes` referral to a skipped peer. A peer the node reached only through a referral is marked the same way. The peer stays in the table until a full bucket needs its slot, and the node still names it in `closer_nodes` answers: the skip is local. The skip ends when the cooldown lapses or when the node inserts or refreshes the peer again, which a request from that peer does.

#### Content Records and TTL

Content records are stored in-memory at the K nodes closest to the hash in keyspace.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Record TTL | 1 hour | Bounds stale record lifetime after eviction |
| Re-publish interval | jittered, mean 40 min, range [30 min, 50 min]; the batching look-ahead sends a record up to 5 min early | Re-published while blob is held, before TTL expiry; jitter spreads the targeted-DoS cost on the receiver set across a 20-minute window per record |
| Max providers per hash | 50 | Well above useful redundancy; bounds record size |
| Max records per node | 1,000,000 | ~450 MB memory at max record size (200 B coverage bitmap + ~250 B index overhead per record); typical records carry far smaller bitmaps |
| Max records per publisher (per receiver) | 100,000 | Bounds a single publisher's storage footprint at any receiver; set well above the chunk count of a large bundle so an honest heavy-caching publisher is never rejected, while the per-node cap still admits multiple such publishers concurrently |

**Per-publisher quota and eviction.** Two limits apply: a per-publisher cap of 100,000 records (hard) and a per-node global cap of 1,000,000 records. The two limits compose as follows:

- When publisher P is at its per-publisher cap, the receiver MUST reject new `StoreRequest`s from P with `StoreAck { accepted: false }`. P's existing records are not evicted by P's own further STOREs, and no other publisher's records are evicted on P's behalf.
- When the global cap is reached but the inserting publisher P is below P's per-publisher cap, the receiver MUST evict the globally-oldest record (by receive time) to make room for the new STORE.

The participating-operator filter is the security boundary against record spam: a publisher must participate to insert at all, so filling slots costs the capacity burn of a participating seat. The per-publisher cap is a fairness bound layered on top. It keeps one publisher's footprint from dominating a receiver's store, so the global set stays a broad sample of the network rather than one node's catalogue. With the cap in place, global LRU for below-quota inserts is safe and ensures that newly participating publishers can always take part in the DHT. Without global LRU, a node reaching capacity with many publishers each at their cap would lock out the next publisher entirely. The per-publisher cap also bounds the surface area of a false-STORE publisher (a node advertising hashes it does not hold) at any one receiver, so the requester's negative candidate cache ([ADR 001 § Candidate cache](001-network.md#candidate-cache)) sees a bounded set of `(NodeId, hash)` pairs to absorb.

A node **stops re-publishing** when it evicts the blob. Stale records self-expire within TTL — no explicit retraction messages needed. **TTL is anchored on the receiver's wall-clock at acceptance time:** the receiver computes `expiry_us = receive_us + record_ttl_us`, where `receive_us` is the receiver's wall-clock microsecond timestamp at acceptance and `record_ttl_us` is the Record TTL parameter above in microseconds (1 hour = 3,600,000,000 μs). `StoreRequest` carries no sender-asserted timestamp, so record lifetime is independent of any clock the holder controls. Each re-publish (scheduled within the jittered re-publish window) refreshes the receiver's record by replacing stored `expiry_us` with one derived from the new `receive_us`, extending effective lifetime ahead of the previous expiry while the holder still has the blob. The re-publish also carries the holder's current `coverage`, so a partial holder that has filled more blocks since its last STORE advertises the wider set on its next cycle.

**Coverage is a stale routing hint, never a serve commitment.** The record is a push record refreshed at most once per re-publish window, so its `coverage` lags the holder's live bitfield — a holder that filled or evicted blocks since its last STORE. A requester uses `coverage` to prune which holders it opens for a given range; the fresh, authoritative coverage is the one a discovery answer carries at query time ([§ Range-keyed partial-holder discovery](#range-keyed-partial-holder-discovery)). For a holder still filling, coverage grows monotonically until the blob is complete or evicted, so a stale "has block `k`" is more often still-true than false; a false positive costs one wasted discovery open, a false negative one missed candidate, both recovered at discovery time.

#### Origin Attestation

A record names a holder. Its origin attestation names the origin that the content came from. The attestation is a seated origin's signed statement: "I serve hash `H` in namespace `n` for `ttl_sec` seconds from `timestamp_us`." The origin signs the EIP-712 type `OriginAttestation(bytes32 hash,uint256 namespaceId,uint64 timestampUs,uint32 ttlSec)` with its operator key. It signs under the `OperatorRegistry` EIP-712 domain, the domain of the `StreamResponse` signature, so the signature binds to one chain and one deployment ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). The type name differs from every other type in that domain, so an attestation never verifies as another message. Nodes check the attestation off-chain. No contract reads it. The record supplies `hash`, so the wire struct does not carry it.

An operator holds an origin seat in namespace `n` when `OriginAssignment.getOrigins(n)` contains it. One origin can hold seats in several namespaces, and one hash can belong to several namespaces. One attestation names one namespace.

**Purpose.** The DHT routes node-to-node pulls, and a participating holder is not a vetted source. Without an attestation, a participating operator can advertise a hash that no origin served. Honest relay nodes then find that operator, pull the hash, cache it and serve it. Content that no vetted origin accepted then spreads on honest operators. With the attestation, a relay pulls only content that a seated origin attests. The attestation also gates serving: a node serves a hash only while it holds a live attestation for it ([ADR 005 § Serving rule](005-protocol.md#serving-rule)). The attestation expires, so the network stops serving a hash within one TTL after every seated origin stops attesting it. The attestation also tells a requester which origin to ask when a record is stale ([§ FIND_VALUE Flow](#find_value-flow-cache-miss--dht-lookup)).

**Validity.** An attestation is valid for hash `H` at time `now` when all of these are true:

1. `namespaceId != 0`. Namespace 0 holds no seats, so it attests nothing.
2. The verifier rebuilds the typed data from `H` and the attestation fields, and the signature recovers to an Ethereum address.
3. The recovered address holds an origin seat in `namespaceId` in the verifier's seated-origin set.
4. The recovered address is in the verifier's registered set: its `OperatorRegistry.getRegisteredNodes` snapshot lists the address as registered. The signer must be registered and seated, and need not participate: an origin registers with no deposit ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)). A seat stays in `OriginAssignment` after its operator leaves, until someone prunes it, so the seat alone does not make an attestation valid.
5. `ttl_sec` is in `[MIN_ATTESTATION_TTL_SEC, MAX_ATTESTATION_TTL_SEC]` = [3,600 s, 86,400 s].
6. The attestation is live: `now − ttl_sec × 10⁶ < timestamp_us ≤ now + MAX_ATTESTATION_FUTURE_SKEW_US` (30 s), with `now` in microseconds. The skew absorbs clock drift between the origin and the verifier. It also stops an origin from stretching a lifetime past the maximum with a future timestamp.

When an origin loses its seat in a namespace, every attestation that it signed in that namespace becomes invalid at the next seat-set read. When an origin leaves the registered set, every attestation that it signed becomes invalid at the next registry read.

**TTL.** The origin picks the lifetime. The node config `cache.attestation_ttl_sec` sets it: default 43,200 s (12 h), bounds as in rule 5, restart required. A seated origin signs its configured TTL into each attestation, so every verifier agrees on the expiry. This needs no network constant and no on-chain parameter. A publisher picks the takedown latency of its content through the TTL that its origins sign.

**Seated-origin set.** Each node keeps the set of `(namespace, operator)` pairs that hold an origin seat. The node reads `OriginAssignment.assignedNamespaces` and `getOrigins` for each namespace at one pinned block. It reads the whole set again every 10 minutes, and early when a lookup finds no seat, at most once a minute. It reads no event log. The set holds every namespace that has an origin, so the node's origin directory reads its `namespace → operators` view from this set and makes no chain read of its own. A seat goes only to an active operator ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)), but the seat stays after the operator leaves, so validity rule 4 also checks the registered set that each node already caches. The set fails closed: before the first successful read it is empty, and no attestation is valid. After that, a failed refresh keeps the last set. The origin directory uses the same posture ([§ FIND_VALUE Flow](#find_value-flow-cache-miss--dht-lookup)).

**How a holder gets an attestation.**

- **Origin.** A seated origin whose own backend holds `H` signs its own attestation on demand. Each `[[cache.origins]]` root lists its namespaces in a required `namespaces` list that the operator sets. The origin signs one attestation in each namespace that a root holding `H` lists and that it holds a seat in. A miss with a non-zero request namespace reads only the roots that list that namespace. A miss with namespace 0 reads every root ([ADR 037 § Origin-tier pull-through](037-regional-proxy-warming.md#origin-tier-pull-through-ranged-fetch--external-outboard)). The origin stamps `timestamp_us` from its own clock and signs its configured TTL. An origin node that holds no seat signs nothing. When its own backend holds a hash that it cannot attest, it asks for an early seat-set read, at most once a minute, so a newly seated origin attests its content within a minute.
- **Relay.** A relay gets the attestation on its pull leg. Every `ok: true` `StreamResponse` carries the serving node's live attestation in `StreamResponseExt.origin_attestation`, a seated origin's own included ([ADR 005 § Serving rule](005-protocol.md#serving-rule)). The relay verifies the attestation, stores it and puts it in each record that it publishes for the hash. The pull path refuses an upstream whose served answer carries no valid attestation when it holds no live attestation of its own for the hash: the requester drops that upstream at discovery, before it ranks or pays it. A handshake that fails this check is an `unattested` fault.

**Store.** A node keeps one attestation per hash and namespace: in each namespace, the valid one that expires last. It persists the store under `<data_dir>/attestations/`, one file per hash and namespace, so the store survives a restart. To serve a request, the node takes the live attestation in the request namespace. When the request namespace is 0 or holds no live attestation, it takes the live attestation that expires last across all namespaces. A namespace is a routing hint, so any live attestation serves the hash. Each `StreamResponse` and each DHT record carries one attestation. Only a seated origin's own signatures keep more than one entry for a hash. A relay converges on one entry (see Refresh step 2).

**Refresh.** From half the lifetime of a held attestation, plus a per-hash jitter of up to a quarter of the lifetime, the node refreshes it. The jitter is random per process. The node tries three sources in order:

1. **Self.** The node's operator holds a seat in the namespace, and an origin root that lists the namespace holds the hash. The node signs a fresh attestation in each namespace whose roots hold the hash. A namespace that no root lists is not signed again, so its attestation expires.
2. **DHT.** The node runs a FIND_VALUE lookup for the hash and takes the freshest valid attestation in the records, in any namespace. It takes that attestation only if it expires later than the held one and is still short of its own half-life. An attestation in another namespace replaces the due entry, so a relay converges on the one attestation that its peers publish.
3. **Origin.** The node sends a voucher-less discovery open to a seated origin of the attestation's namespace. It tries the attesting origin first, then the namespace's origin directory, at most 3 origins. It keeps the attestation that the served answer carries and cancels the stream. The open costs the origin a response signature, at most one attestation signature per half-life, and no egress.

A refresh runs only while the node holds the blob. The node drops an attestation for a blob that it does not hold instead of refreshing it. A refresh that finds nothing retries after 10 minutes. The refresh task ticks every 60 s. Each tick runs at most 256 jobs, 8 at a time. It runs the live attestations first, the soonest to expire first, then the expired ones, then the wanted hashes. When the held attestation expires and no refresh found a fresher one, the node stops serving the hash and stops publishing records for it. While the node still holds the blob, it keeps the expired attestation and keeps retrying the refresh, so the hash serves again when an origin of its namespace attests it again. When the node no longer holds the blob, it drops the attestation.

**Wanted hashes.** A node can hold a blob with no attestation at all, for example after it lost its attestation store. A request for such a hash gets `Declined`, and the node marks the hash wanted. The refresh task runs a FIND_VALUE lookup for each wanted hash, at most once every 10 minutes, and keeps the freshest valid attestation in the records. The node tracks at most 4,096 wanted hashes. It stops wanting a hash when it keeps an attestation for it or no longer holds the blob.

Caches mostly refresh from each other through the DHT. The origin load is therefore about one signature per hash per refresh period, not one per cache.

**Consequences.**

- **Takedown latency.** When every seated origin stops attesting a hash, the network stops serving it within the attesting origin's TTL (at most 24 h).
- **Unseating.** When governance removes an origin's seat, its attestations in that namespace become invalid at each node's next seat-set read.
- **Origin liveness.** A hash stays available only while some seated origin of its namespace signs within one TTL. When every seated origin of a namespace is offline for longer than the TTL, its content leaves the network. A publisher that wants resilience seats more than one origin.

**Accountability.** No contract reads the `OriginAttestation` type. An origin signs `ok: true` on each serve, and that signature attributes the serve to its operator key ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). Governance can unseat an origin that sources unlawful content, and un-vet its publisher ([ADR 011 § Hash evasion](011-content-takedown.md#hash-evasion)).

**Who checks.**

- **Requester.** The requester checks the attestation of each provider before it opens a stream to that provider ([§ Lookup integrity](#find_value-flow-cache-miss--dht-lookup)). It checks the attestation in each served answer before it ranks or pays the upstream. These checks protect the requester itself, so a receiver that stores invalid records cannot defeat them.
- **Receiver.** The receiver checks the attestation before it stores a record ([§ STORE Flow](#store-flow-cache-event--dht-publish)). It rejects an expired, out-of-bounds or unseated attestation. This check bounds record spam. A re-publish that carries the same attestation bytes as the stored record reuses the recovered signer. A re-publish keeps whichever valid attestation expires last. A receiver leaves a record out of `FindValueResponse.providers` when the record's attestation expired or its signer lost its seat in the attested namespace.

#### STORE Flow (Cache Event → DHT Publish)

When a node verifies its first 64 MiB block of blob H — on any verified partial, not only on `Complete` — and holds a live, valid origin attestation for H ([§ Origin Attestation](#origin-attestation)):

1. Identify the K+3 closest nodes to H from the local routing table. The three positions beyond K are overflow targets — publishing to a wider set than the minimum required by the routing geometry means an attacker forcing record expiry by suppressing receivers must take down K+3 hosts rather than K.
2. Send a `StoreRequest { hash: H, holder: self.node_id, coverage, attestation }` to each, where `coverage` is the holder's current block bitmap for H and `attestation` is the origin attestation that the holder stores for H.
3. Schedule the next re-publish at `T + uniform(30 min, 50 min)`, where `T` is the local wall-clock at which the publisher last took this blob for step 2. The jitter is drawn independently per record so the next re-publish window for a given hash is not predictable from outside the publisher.

**Re-publish.** Re-publish reuses the same step 1–2 sequence with a fresh jitter draw per step 3; missed slots (e.g., local downtime) re-fire at the next scheduler tick rather than back-filling. Each re-publish carries the attestation that the holder holds at that time. A holder whose attestation expired publishes nothing for the hash.

**Drain cycle.** The re-publish scheduler ticks once per second. A tick with no due record sends nothing. A tick with at least one due record starts a drain cycle. The cycle takes every due record. The 32-hash cap below does not apply to these records. Then the cycle looks ahead. It takes the records due within the next 5 minutes, in due order. It takes a record only if the record has a receiver and each receiver's set in the cycle stays at or below 32 hashes. The cycle stops at the first record that fails this test. That record and every later record stay scheduled. A cycle that starts less than 2 seconds after the previous drain cycle does not look ahead.

The look-ahead is necessary. Per-record jitter spreads due times thinly. A one-second tick alone holds about one hash per receiver. Without the look-ahead, each batch carries one hash, and each hash costs its own stream, frame and ack.

An early re-publish only shortens the refresh gap of a record. The refresh gap is the time between two STOREs of one record to one receiver. The step 3 draw keeps the gap at or below 50 minutes, inside the 1-hour TTL. The 5-minute look-ahead keeps the gap at or above 25 minutes. The step 3 draw starts at the drain cycle that takes the record. The next window is thus `uniform(30 min, 50 min)` from that cycle, less at most 5 minutes.

The 32-hash cap keeps one look-ahead batch below the 40-token per-peer burst ([§ DHT Rate Limiting](#dht-rate-limiting)). The spare 8 tokens are for the same publisher's lookups and eager STOREs. The cap applies to one cycle only. The 2-second spacing lets the per-peer bucket of a receiver refill between cycles: at 20 tokens per second, 2 seconds refill the full burst of 40. Thus, at a receiver on the baseline limits, a look-ahead batch finds a full bucket, unless other traffic from the same publisher used it.

**Batched STORE.** When a publisher has multiple hashes to send to the same receiver — typically at cold start ([§ Bootstrap](#bootstrap)) or when re-publish windows across cached blobs concentrate on overlapping receiver sets — it sends a single `BatchStoreRequest { entries, holder }` covering all `(hash, coverage, attestation)` entries destined for that receiver instead of separate `StoreRequest` RPCs. The re-publish scheduler groups the hashes of a drain cycle by receiver (each hash's K+3 closest nodes) and sends each receiver its set as one or more batches. The receiver checks the `holder == authenticated QUIC NodeId` equality once for the batch (the field is a single `NodeId`, not per-hash) and applies the remaining admission rules per-hash (per-publisher quota with two-tier eviction, participating-operator check, origin attestation check, rate-limit accounting per [§ DHT Rate Limiting](#dht-rate-limiting)). The reply is `BatchStoreAck { results }` with per-hash outcomes in request order. Receiver-anchored TTL is computed per-hash from a single `receive_us` for the batch. The eager publish on a fresh cache event carries a single hash and uses per-hash `StoreRequest` — a size-1 batch buys nothing.

Batch size is bounded at 192 entries. Each entry is a hash, a coverage bitmap and an origin attestation. The bitmap is `ceil(blocks / 8)` bytes, one bit per 64 MiB block, so even a 64 GiB blob's coverage is 128 bytes. The attestation is at most 113 bytes on the wire: the 32-byte namespace, a varint `u64` timestamp (at most 10 bytes), a varint `u32` TTL (at most 5 bytes) and the 65-byte signature with its length prefix. A full entry is therefore at most 347 bytes, and 192 entries with the holder keep a full batch at 66,659 bytes, inside `MAX_DHT_FRAME` (72 KiB). Publishers split larger publish sets into multiple batches. A `BatchStoreRequest` with `entries.len() > 192` is rejected by closing the stream with `MALFORMED_MESSAGE` (`0x03`) per [ADR 013 § Application Error Codes](013-schema-evolution.md#application-error-codes); the publisher is expected to fix the request shape and retry, not back off.

Each coverage bitmap is separately bounded at decode: the largest blob partial-holder discovery represents is 100 GiB, which spans 1,600 discovery blocks and bit-packs to a 200-byte bitmap, so a `Coverage` longer than that names more blocks than any advertisable blob spans and is rejected as `MALFORMED_MESSAGE`. A blob larger than this is published as a bundle of smaller whole-file blobs, each independently discoverable, rather than one monolithic blob. This is a wire representability bound, not a serving cap — a node may hold and serve a larger blob (subject to its own `max_blob_size_mb`); it simply cannot advertise partial coverage for one over the DHT. This bound is independent of the per-publisher record quota and composes with it: stored memory per publisher is at most `record cap × 2,048 bytes`, so a participating publisher cannot pin arbitrary receiver memory by publishing records whose bitmaps are larger than any real blob's block count. The bitmap carries no `num_blocks` field, so the byte length is the only wire-checkable bound; a receiver still clamps bit interpretation to the blob's own block count at query time (spurious high bits in the trailing byte are ignored, never trusted as coverage).

`BatchStore` / `BatchStoreAck` are part of `cdn/dht/v1` from the first deployment: every DHT node implements them, so there is no per-hash fallback path and no support negotiation. The motivation for batching and the modeled bandwidth savings are in [§ DHT Bandwidth Analysis](#dht-bandwidth-analysis).

The receiving node MUST reject any record whose `holder` does not equal the authenticated NodeId of the inbound QUIC connection. NodeIds are 32-byte ed25519 public keys ([§ Routing Table](#routing-table)) and iroh's QUIC handshake authenticates the connection against that key, so the equality check binds the record to its claimed holder without a per-record holder signature. This depends on the publisher-only re-publish model ([§ Content Records and TTL](#content-records-and-ttl) and [§ STORE Flow (Cache Event → DHT Publish)](#store-flow-cache-event--dht-publish) step 2): records are pushed directly by the holder to the K-closest nodes and never propagated peer-to-peer. If a future scheme introduces peer relay of records (e.g., Kademlia replication-on-churn), receivers no longer have a direct authenticated connection to `holder` and a per-record signature MUST be reintroduced. In that case an in-scope sender timestamp MUST also be reintroduced inside the signed body — otherwise the captured signed bytes are constant and trivially replayable, defeating the signature. The receiver MUST additionally verify that `holder` is in the cached participating set for the current epoch (populated from `OperatorRegistry.getRegisteredNodes()` per [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow)) before accepting the record. That set holds each NodeId that at least one participating address claims. A publisher whose NodeId is not in it is rejected with `StoreAck { accepted: false }`. The two checks need no signature and no chain read for each message: an address that claims a NodeId without its key cannot open a connection as that NodeId, so it cannot store under it. The receiver MUST also verify the record's origin attestation ([§ Origin Attestation](#origin-attestation)) and reject a record with an invalid attestation with `StoreAck { accepted: false }`. The attestation is not a holder claim: it is a seated origin's signed statement about the hash, so it stays valid when a holder other than the origin carries it. Receiving nodes do **not** verify that the holder actually has the blob, nor that its advertised `coverage` is accurate — that is the discovery open's job. A false STORE publisher (a node claiming to hold a blob it does not) fails at the discovery open, degrading its reputation; an inflated `coverage` wastes one requester's discovery open against a holder that does not serve the claimed range, a reputation matter ([ADR 008](008-reputation.md#adr-008-reputation-system)) and nothing more. **Note:** "publisher" in this ADR refers to a node publishing a DHT STORE record (an act of advertising). It is distinct from the on-chain *content publisher* identity defined in [ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces), which is an Ethereum address registered in `PublisherRegistry`. Where confusion is possible this ADR uses "STORE publisher" or "holder" for the DHT-record sender.

#### DHT Rate Limiting

`cdn/dht/v1` inbound requests are subject to two layered token-bucket rate limits applied **before** any routing-table lookup, per-publisher quota check, or response serialization. A request must pass both layers to be admitted; failing either layer closes the stream with QUIC application error code `0x10` (`RATE_LIMITED`) per [ADR 013 § Application Error Codes](013-schema-evolution.md#application-error-codes).

| Layer | Sustained rate | Burst | Source |
|-------|----------------|-------|--------|
| Per-peer (NodeId) | 20 requests/sec | 40 | The source iroh `NodeId` on the QUIC connection |
| Global | 1000 requests/sec | 2000 | All inbound DHT traffic across all peers |

Checks fire narrowest-first (per-peer → global). The global layer charges its token only after the per-peer layer admits the request. A request that its own peer bucket refuses therefore spends no token of the global budget, so one `NodeId` that floods past its cap cannot starve the other peers. Each admitted `FindValueRequest`, `FindNodeRequest`, or `StoreRequest` consumes exactly one token from each bucket. Admission decisions for these three variants do not inspect message-type-specific contents. `BatchStoreRequest` uses a two-stage variant of the same rule (see § Batch token accounting below) that keeps narrowest-first ordering intact while charging per-hash cost.

**Batch token accounting.** A `BatchStoreRequest` is admission-tested in two stages so the rate limit fires before any deserialization of the request body:

1. **Frame admission.** Consume 1 token from each bucket to admit the inbound frame, identical to per-hash STORE. If any layer is exhausted, reject with `RATE_LIMITED` without deserializing the body — an attacker mounting oversized-batch floods is rate-limited at this stage before paying deserialization cost.
2. **Per-hash admission.** Deserialize the request header to obtain `n = entries.len()`. Verify the batch-level `holder == authenticated QUIC NodeId`; reject the entire batch with `MALFORMED_MESSAGE` if not. Let `b = min(remaining_tokens_per_peer, remaining_tokens_global)`. Consume `min(b, n - 1)` more tokens from each bucket. The first `k = 1 + min(b, n - 1)` entries pass through per-entry processing (per-publisher quota with two-tier eviction, participating-operator filter, origin attestation check); the remaining `n - k` entries are marked `accepted: false` in the ack without further processing.

Total tokens consumed: `k`, matching what the per-hash equivalent would have charged. The work done per second is bounded the same whether the publisher sends `n` separate `StoreRequest`s or one `BatchStoreRequest` of size `n`. The wire-framing, `holder`-de-duplication, and ack-shape savings are real; the throughput ceiling is unchanged. Partial admission avoids forcing a publisher to retransmit a full batch when only the tail is over budget — the ack identifies rejected hashes by their request-order position, and the publisher retries only those.

**Why these two layers.** The per-peer layer bounds a peer that keeps its `NodeId`. Any QUIC client can initiate a `cdn/dht/v1` connection and rotate `NodeId` at zero cost (the STORE participating-operator check applies only after admission, and FIND_VALUE / FIND_NODE require no participation at all), so a peer that rotates its `NodeId` meets only the global cap. The global cap bounds the node's routing-table-lookup and response-serialization capacity against all requesters together. The node keys no layer on the source IP. The relay does not show the client address to the node, so an attacker that dials through a relay skips such a layer at no cost. Honest peers behind one NAT share one address, so such a layer refuses them together ([#2505](https://github.com/decdn/decdn/issues/2505)). The asymmetry between cheap request (`FindValueRequest` is 65 bytes on the wire) and expensive response (full k-bucket walk plus serialization of K closer-node entries) is what makes DHT flooding economical to mount without these limits.

**Interaction with the per-publisher quota.** STORE admission additionally consumes one slot from the publisher's record quota ([§ Content Records and TTL](#content-records-and-ttl)); the rate limit fires first, so a rate-limited STORE never consumes a quota slot. FIND_VALUE responses that route the requester onward (via `closer_nodes`) do not multiply rate-limit consumption on the responder — one inbound request, one bucket token, regardless of response size.

**Observability.** `decdn_dht_rate_limit_rejected_{per_peer,global}_total` — two unlabeled sibling counters, the same shape as the `cdn/client/v1` request-limit metric. Siblings rather than one `layer`-labelled counter, per the sibling-counter convention ([appendix-observability.md § Reason splits](appendix-observability.md#reason-splits-sibling-counters-not-labels)); no single labelled `decdn_dht_rate_limit_rejections_total` counter exists; the two sibling counters above are the only export.

#### FIND_VALUE Flow (Cache Miss → DHT Lookup)

When a node gets a cache miss for hash H and the candidate cache has no valid entry:

1. Check local routing table for the α (=3) closest nodes to H.
2. Send parallel `FindValueRequest { hash: H }` to all α nodes.
3. Iterate: each responder returns known providers (each a `Provider { node, coverage, attestation }`) or closer nodes (standard iterative Kademlia). Apply the lookup-integrity filters below to each response before incorporating it into the candidate set.
4. Continue until providers are found or lookup converges (no closer nodes returned). The `FindValueRequest` carries no range — the query is hash-level, Kademlia semantics are unchanged, and coverage is response-side only. A requester seeking a specific range MAY drop providers whose (stale) `coverage` shows no overlap with it before the discovery opens, pruning the candidate set; a requester composing a whole blob keeps them all.
5. Randomize the surviving provider set, then send each provider a discovery open (`cdn/client/v1`, no voucher) to confirm live availability, measure latency, and read the holder's **fresh** coverage ([§ Range-keyed partial-holder discovery](#range-keyed-partial-holder-discovery)).
6. Order the providers by unified node selection score ([ADR 001](001-network.md#node-selection-algorithm)) and give them to one acquire loop, which assigns disjoint ranges across the covering providers ([ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1)). A blob with one provider gets a lane set of size one. Deliver via `cdn/client/v1`.

**Lookup integrity.** Four requester-side invariants govern lookup result acceptance. The first three apply in order to each `FindValueResponse`. The fourth applies to each provider before the requester opens a stream to it:

1. **XOR distance check on `closer_nodes`.** The requester MUST drop any `closer_nodes` entry whose XOR distance to the target hash is not strictly less than the responder's own. A responder that returns "closer" nodes that are not in fact closer is attempting to redirect the lookup; honest Kademlia responders never produce such entries. Offending entries are dropped without affecting honest entries from the same response.
2. **Participating-operator filter on `closer_nodes` and `providers`.** The requester MUST filter both fields against its cached participating-operator set for the current epoch ([ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) registry cache). It silently drops a NodeId that does not participate. The DHT routing pool holds participating operators only, and STORE receivers reject a publisher that does not participate at admission ([§ STORE Flow (Cache Event → DHT Publish)](#store-flow-cache-event--dht-publish)), so such an entry in either field is either responder misbehavior or stale state on the responder's side. Filtering at the requester ensures lookup iteration only routes through nodes that can legitimately participate and discovery opens only reach nodes that can legitimately hold records.
3. **Negative candidate cache consultation on `providers`.** The requester MUST consult the negative candidate cache ([ADR 001 § Candidate cache](001-network.md#candidate-cache)) and drop any `(NodeId, H)` pair present. A NodeId that already refused a discovery open for H within the cache TTL gets no new discovery open for H during that window; this bounds the cost of false-STORE publishers at the K-closest receivers to one refused open per requester per cache window.
4. **Origin attestation on `providers`.** The requester MUST verify a provider's origin attestation ([§ Origin Attestation](#origin-attestation)) before it opens a stream to that provider, and MUST drop a provider whose attestation is invalid. The requester recovers each distinct attestation once per lookup: relays that pulled from one origin often carry the same attestation, and a repeat reuses the first verdict. A valid attestation also names its origin for the fallback below, even when invariant 3 drops its provider. This check is load-bearing: a receiver that stores records with invalid attestations cannot make the requester pull from their holders.

After the first three filters, the requester MUST randomize the order of the surviving provider set before it sends the discovery opens. Responder-side ordering is not authoritative: the wire protocol cannot enforce honest ordering on the response side, and a modified responder can deterministically promote attacker-controlled NodeIds to bias selection. Randomization on the requester is the load-bearing defense against ordering manipulation.

**Fallback:** if DHT returns no providers (or all returned providers are filtered out by the lookup-integrity checks), the requester falls back to origins, in this order:

1. **Attesting origins.** Each record with a valid attestation names the seated origin that signed it. The requester maps each signer to its NodeId through `OperatorRegistry.nodeIdOf` and sends those origins discovery opens. A record that invariant 3 or the requester exclusion below removed still names its origin. So a stale record still routes the requester to the origin that the content came from.
2. **Origin directory.** For a `namespaceId != 0` request, the requester reads the namespace's on-chain origin directory (below).

A node that runs the lookup for a request from another node also drops that requesting node from the DHT answer before this test ([ADR 037 § Node serving](037-regional-proxy-warming.md#node-serving-window-paced-pull-through)), so an answer that names only the requester falls back to the origins. If no origin answers either, the blob is not available in the network.

**Partial-coverage fallback:** a DHT answer can name only partial holders. This rule applies to the ranged pull leg ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). During the discovery round, the requester tracks the union of the answered holders' coverage. The largest proven blob size sets the block count, and only blocks below it count. A holder that serves the span proves the size in its answer. A partial holder that does not hold the span refuses with `NotFound`, proves no size, and names the blocks it holds ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). Its blocks still count once some holder proves the size. If the union does not cover every block after the discovery round, the requester takes the origin candidates of the fallback above. It opens the origin candidates that the discovery round did not already open, until the union covers every block. An origin serves every block, so its answer normally closes the union. Each round opens at most `node_pull_open_fanout` candidates, so this fallback at most doubles the opens of one miss. The requester applies the same test to a candidate-cache hit on the ranged pull leg: a cached set that does not cover every block counts as a cache miss, and the requester runs a fresh lookup and discovery round.

**Assigned origins:** an assigned origin — one that an attestation or the origin directory names — answers a discovery open from its backend as a holder, for any requester, because serving its own backend is not a miss path ([ADR 005 § Pull-through](005-protocol.md#pull-through)). The requesting node is a participating operator, so no other node runs a miss path for it: a `NotFound` from an origin means the origin lacks the blob.

**Refusal before commit:** after the header handshake, the requester knows the blob size, which the upstream's size proof proves ([ADR 005 § Bounded byte ranges](005-protocol.md#bounded-byte-ranges)). Before it sends `ok: true` to its own client, it checks that its candidates cover every block of the range that it must pull, up to `max_blob_size` plus one chunk group from the offset of the pull. It judges each candidate's coverage against the proven size. If a block has no candidate, the requester refuses the request with `NotFound`. The client can then fail over to another node. It does not get a stream that ends short after `ok: true`.

**Origin discovery.** A requester that prefers an origin for a hash (e.g., a cache-miss pull where freshness from a publisher-committed source is desirable) has two sources. The first is the DHT: `StoreRequest` has the same wire format for an origin and a cache holder, but every record's attestation names the seated origin that attests the hash. The second is the namespace: when the request carries a non-zero `namespaceId`, the requester reads `OriginAssignment.getOrigins(namespaceId)`. Any active operator in that set is a candidate origin for the whole namespace. There is no on-chain hash→namespace lookup. A record's attestation names one namespace that its signer attests the hash in, and the origin directory of that namespace is a refresh source ([§ Origin Attestation](#origin-attestation)). A request with `namespaceId == 0` does not name its namespace, and the attesting origins are then its only origin source ([ADR 002 § Retrieval by namespace](002-content-addressing.md#retrieval-by-namespace)). Both sources are **routing** signals only — a requester uses it to prefer a publisher-committed source; a node never uses it to authorize or refuse a serve. A node serves a hash while it holds a live attestation for it in any namespace (the request's `namespaceId` is a routing hint, not a trust anchor, [ADR 002 § Hash-to-namespace association](002-content-addressing.md#hash-to-namespace-association)).

For a `namespaceId != 0` request, the on-chain origin set is the directory of last resort if the DHT and its attesting origins give no provider, or only providers that do not cover every block: the operators that `OriginAssignment.getOrigins(namespaceId)` returns ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)). The requester resolves the directory from state that it already holds, and makes no chain read for a lookup. It takes the namespace's operators from the seated-origin set ([§ Origin Attestation](#origin-attestation)). It maps each operator to its NodeId through its `OperatorRegistry.getRegisteredNodes` snapshot, which holds the same `operator → NodeId` binding as `OperatorRegistry.nodeIdOf` ([ADR 003 § NodeId-to-Ethereum Binding](003-payments.md#nodeid-to-ethereum-binding), [ADR 016 § Off-Chain Read API](016-contract-interactions.md#off-chain-read-api-client--node-bootstrap)). It keeps the NodeIds that the snapshot holds as registered, and sends those NodeIds discovery opens directly. This fallback is uncommon — under normal operation the DHT contains entries for every actively-serving authorized origin — but provides a deterministic recovery path during DHT churn or bootstrap. A `namespaceId == 0` request names no namespace, so it has no directory: discovery is the DHT and its attesting origins, and a hash with no valid record fails with `NotFound`. The origin directory fails closed. Before the first successful read of the seated-origin set, or when the `OriginAssignment` / `PublisherRegistry` addresses are unconfigured, the directory is empty. Resolution then yields no origin candidate, so the fallback finds no origin and never routes to a wrong one. A failed refresh keeps the last set.

This fail-closed guarantee is the **cold** case: an empty or never-resolved directory. It bounds what an *unknown* namespace resolves to, not how fast a *known* one reacts during an outage. A node's resolved directory is a live in-memory projection maintained from periodic snapshot reads; the authorization check does no live RPC read (it consults only the cached origin set and the cached registered set) and the caches are not invalidated on a failed refresh. So a **warm** namespace — one already resolved before the RPC went away — keeps serving its cached authorization through a transient outage: it favors availability and serves stale, healing when the next successful snapshot read applies any change. The staleness window is bounded by the outage duration, and the conservative direction there is a de-authorization that lags (a revoked origin briefly still authorized), not an un-authorized one admitted.

### Range-keyed partial-holder discovery

A holder that has only some 64 MiB blocks of `H` is serving supply: disjoint blocks compose the blob from several partial holders, so serve load and revenue distribute across the population instead of funnelling onto full holders. Two discovery surfaces carry coverage, split by volatility.

**DHT record — stale routing hint.** The provider record carries the holder's `coverage` ([§ Content Records and TTL](#content-records-and-ttl)). It is node-facing (a cache-missing node's `FIND_VALUE`) and refreshed at most once per re-publish window, so it seeds admission: a requester prunes which holders it opens for a wanted range and never treats it as a serve guarantee.

**Discovery answer — fresh authority.** Every `StreamResponse` carries the same 64 MiB coverage bitmap as an **unsigned** field in `StreamResponseExt` ([ADR 013 § Tier 1](013-schema-evolution.md#adr-013-schema-evolution)), derived per answer from the holder's live bitfield, so it is always current. A requester confirms coverage here before it commits a payment lane for a range. A refusal that names blocks marks a partial holder that does not hold the requested span.

**Coverage is unsigned.** The signed fields `{hash, ok, rate_per_mb, timestamp_us}` ([ADR 005 § Signer binding](005-protocol.md#signer-binding)) do not include the bitmap. No decision that needs an attributable author reads coverage detail: a requester checks the bitmap against the signed `ok` and drops a mismatch (the consistency rule below). So the bitmap is unsigned. That also keeps the 64 MiB granularity a freely tunable knob rather than a typehash-frozen field. Serving any range of a blob signs `ok: true` over `H`, so every actual serve stays attributable whatever the bitmap says.

An **origin-serve-capable** node — one that serves the span from its origin backend with a proven size rather than from cache — sets every bit: it read the proven size to answer at all, so it knows the block count, and it will serve any block by reading it from its backend and verifying it against `H` on delivery. So `coverage` states what the sender will serve, not only what it has cached: a cache holder advertises its whole cached blocks, an origin advertises all of them, and a node that is both advertises all. A cache holder that serves a requested span it holds only in part also names the blocks that the span touches, because it serves them. A non-origin never names a block it does not serve.

**Consistency rule.** The signed `ok` and the coverage bitmap agree for the requested span ([ADR 005 § Coverage consistency](005-protocol.md#coverage-consistency)): an `ok: true` answer covers every block that the span touches below the proven size, and an `ok: false` answer has an empty bitmap or one that does not cover the span. Every requester MUST drop a response that breaks the rule. No requester scores it. The bitmap is not in the signed set, so the mismatch has no attributable author. This is the same posture as an `operator_sig` that does not recover ([ADR 005 § Signer binding](005-protocol.md#signer-binding)): a response the signature does not attribute MUST NOT be scored against the peer. The signed `ok` stays authoritative: a requester pays only on `ok: true`, so a node earns nothing from the bitmap without signing stream evidence. The empty blob (its root is the BLAKE3 hash of zero bytes) is the one exception. It spans zero blocks, so its bitmap is empty on a holder and on a non-holder. For that hash the requester checks that the bitmap is empty and reads `ok` alone. The requester keys this exception on the hash it asked for, which the signature covers, not on a size. The empty blob has no block, so no node announces it to the DHT. A requester learns who serves it from the signed `ok` in a discovery answer.

**Partial holders serve their ranges.** A holder serves any verified range it holds from cache, over the ordinary `cdn/client/v1` bao verified-range path ([ADR 038](038-bao-verified-range-streaming.md#adr-038-bao-verified-range-streaming-on-cdnclientv1)) — no longer gated on `Complete`. Serving is range-granular (16 KiB bao chunk groups); only discovery is quantized to 64 MiB blocks, so a holder can serve finer than it advertises. A request for a range it does not hold falls to the existing warm-on-miss origin chain ([ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)), unchanged.

**Node assembly.** On a cache miss, a node discovers partial holders via `FIND_VALUE`, confirms coverage by discovery open, and composes the blob by assigning disjoint blocks across covering holders — the [ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1) scheduler driven on the node's own pull leg. The assembly is **demand-windowed**: the node fills only within the serve frontier's credit window, so it becomes a full holder exactly when the client consumes the whole blob and otherwise holds the demanded prefix. A block no holder covers is warmed once from origin, and the warmer's new partial coverage becomes discoverable supply for the next requester.

#### Bootstrap

On node startup:

1. Build initial routing table from the on-chain registry's participating set for the current epoch (the same source nodes build their peer view from in [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow)).
2. Issue `FindNode(self.node_id)` to initial peers — standard Kademlia self-lookup that populates k-buckets.

The registry-seeded peer list participates in DHT lookups immediately, so there is no separate bootstrap window during which content discovery is unavailable. If a `FindValue` lookup returns no providers during the first few seconds — before k-buckets are populated — the on-chain origin directory provides the deterministic fallback.

**Cold-start re-publish scheduling.** A node holding C cached blobs at startup must establish DHT records for all of them. The publisher MUST draw a per-record jitter from `uniform(0, 40 min)` for each blob's first re-publish after startup, independently per record. The window matches the steady-state mean re-publish cycle (40 min — the mean of `uniform(30, 50)`), so bootstrap rate matches steady-state rate by construction. Subsequent re-publishes use the standard `uniform(30 min, 50 min)` interval per [§ STORE Flow (Cache Event → DHT Publish)](#store-flow-cache-event--dht-publish). Naive "re-publish everything on the next scheduler tick" implementations are non-conforming: at moderate cache sizes a single-tick re-publish issues `C × (K+3)` STOREs in one window, saturating the per-peer rate limit at every receiver and turning startup into a multi-minute rate-limited drip. See [§ DHT Bandwidth Analysis](#dht-bandwidth-analysis) for the throughput model.

**Re-seed after a lost commit window.** A publisher schedules the first publish of a newly-cached blob from an internal cache-commit event. That event channel is bounded and best-effort: under sustained commit pressure it drops events, and the cache does not retain the dropped hashes. The publisher MUST then re-derive the full set of hashes it advertises and seed each one that is not already scheduled. Each re-seeded record draws its own offset from `uniform(0, 40 min)`, the same window as cold start. An immediate bulk re-publish is non-conforming here for the reason it is non-conforming at boot: it issues `C × (K+3)` STOREs in one window and saturates the per-peer rate limit at every receiver. Each re-derivation reads the advertised set once, at its start. A drop that happens after that read MUST cause another re-derivation, so a blob is never left waiting on a snapshot taken before its own commit. A blob missed by a dropped event thus becomes discoverable within one cold-start window of the re-derivation that observes it, not at the next process restart.

### DHT Bandwidth Analysis

Per-RPC wire costs (32B hashes and NodeIds, varint framing, QUIC stream overhead). Each `FindValue` provider carries a range-keyed `Coverage` bitmap and an origin attestation alongside its `NodeId` (§ Content Records and TTL, § Origin Attestation). The attestation is ~109B typical and 113B at most. A single-block holder's per-provider cost is ~143B. A provider at the 200-byte bitmap cap costs 347B. Every DHT read refuses a frame above `MAX_DHT_FRAME` (72 KiB, [ADR 013 § Wire Framing](013-schema-evolution.md#wire-framing)). The largest message, a full `BatchStore`, is 66,659B:

| RPC | Request | Response | Round-trip typical |
|-----|---------|----------|--------------------|
| FindValue | ~100B | ~800B typical, 18,025B max (50 providers × 347B + 20 closer_nodes × 32B + framing) | ~900B |
| Store | ~220B | ~70B `StoreAck` | ~290B |
| FindNode | ~100B | ~700B (20 closer_nodes) | ~800B |
| BatchStore | 66,659B max (192 entries × up to 347B) | 195B max `BatchStoreAck` | depends on batch size |

#### Steady state

STORE re-publish dominates and scales with cached blob count C, **not** network size N. Each STORE targets K+3 receivers regardless of N; a receiver's inbound rate from any one publisher decreases as 1/N while the publisher count increases as N, leaving total per-receiver inbound constant in N. With K+3=23 targets and 40-minute average re-publish cycle:

| C (cached blobs/node) | STORE bandwidth (per node, each direction) | Notes |
|-----------------------|---------------------------------------------|-------|
| 100 | ~2 Kbps | Light client |
| 1,000 | ~20 Kbps | Typical participating operator |
| 10,000 | ~200 Kbps | Heavy-caching operator |
| 100,000 | ~2 Mbps | Heavy-caching node |

FIND_VALUE traffic scales with the cache-miss rate M and weakly with N (hop count grows as log N, mitigated by α=3 parallelism). At N=500 and M=1 miss/sec: ~15 RPCs per miss × ~900B/RPC ≈ 110 Kbps outbound. FIND_NODE bucket-refresh traffic (every 1 hour per bucket × ~3 RPCs/refresh) is ~1.4 Kbps — negligible.

At a representative operating point — C=10,000, M=1 miss/sec, N=500 — total per-node DHT bandwidth is ~300–450 Kbps in each direction.

#### Bootstrap surge

A restarting publisher with C cached blobs needs `C × (K+3)` STOREs to fully populate DHT records. At C=10,000: 230,000 STOREs. The natural spread mechanism is per-record jitter on cold start ([§ Bootstrap](#bootstrap)): with `uniform(0, 40 min)` draws, bootstrap rate is `230,000 / (40 × 60) ≈ 96 STOREs/sec` averaged across all receivers, matching steady-state rate by construction (the window equals the steady-state mean cycle of 40 min). This fits comfortably within the rate-limit budget. Without per-record jitter at cold start, the same 230,000 STOREs deliver in a single scheduler interval, saturating the per-peer rate limit at every receiver. The cold-start jitter requirement is what makes bootstrap the publisher's problem to schedule rather than the receiver's problem to absorb.

#### Headroom against rate limits

At C=10,000 and N=500 steady state, the per-peer inbound STORE rate is `(C × (K+3)) / (N × cycle_sec)` ≈ 0.19/sec average. A drain cycle batches this load. A batch that carries early records charges one receiver at most 32 tokens ([§ STORE Flow (Cache Event → DHT Publish)](#store-flow-cache-event--dht-publish)). This fits the per-peer burst of 40:

| Bucket | Modeled steady-state load | Limit ([§ DHT Rate Limiting](#dht-rate-limiting)) | Headroom |
|--------|---------------------------|----------------------------------------------------|----------|
| Per-peer (NodeId) | ~0.19/sec avg, ≤32 tokens per batch with early records | 20/sec, burst 40 | batch fits the burst, ~100× sustained |
| Global inbound | ~95/sec STORE + ~10–50/sec FIND_VALUE serving ≈ 100–150/sec | 1000/sec | ~7–10× |

The limits are conservative ceilings on adversarial load, not steady-state operating targets. Operators may tighten or loosen them; the table above is the baseline for what's economically justifiable at the analyzed parameters.

#### Bottleneck regimes

Three asymptotic regimes inform protocol-level optimizations:

- **Low C (≤1,000).** DHT bandwidth is a rounding error against ordinary delivery traffic. No DHT-specific optimization warranted.
- **Moderate C (10,000–50,000).** DHT bandwidth becomes noticeable. The bottleneck is QUIC stream-setup overhead — 230,000 STOREs at C=10,000 bootstrap cost ~39 MB total, of which ~12 MB is per-stream framing, ~7 MB is repeated `holder` field across every request, and ~7 MB is repeated `hash` field across every per-RPC ack. Batched STORE collapses concentration into one RPC per publisher-receiver pair per drain cycle (at most 32 hashes per batch that carries early records ≈ 7,200 batches total), with a `Vec<bool>` ack carrying per-hash outcomes in request order (no hashes repeated). Total bootstrap bytes-on-wire drop to ~8–9 MB — **about an 80% reduction**, of which ~30 percentage points come from framing elimination, ~20 from `holder` de-duplication, and ~20 from ack-shape compaction (bitmap-style ack instead of per-result hash). These figures exclude the origin attestation: ~83B per entry, ~19 MB across 230,000 STOREs, the same with or without batching. Specified in [§ STORE Flow (Cache Event → DHT Publish)](#store-flow-cache-event--dht-publish) and [§ DHT Rate Limiting](#dht-rate-limiting).
- **High C (≥100,000).** DHT dominates and per-publisher STORE bandwidth exceeds 1 Mbps. The protocol does not impose a ceiling on C; operator-policy caps on cached-blob count become the relevant capacity-planning lever.

### Popularity Signals and Market Dynamics

Content discovery in an incentive-driven network lets nodes learn what content is in demand. Realized demand is served reactively: a node that receives a cache miss for hash H serves it by window-paced pull-through, warming its cache as a paid, loss-bounded side effect of delivery ([ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)). Nodes do not acquire content ahead of a paying request — content propagates on the real, paid demand path plus explicit operator pinning.

#### Local cache-miss demand is reactive

A node that gets a cache miss for hash H serves it reactively by window-paced pull-through, warming its cache incrementally as a paid side effect of delivery ([ADR 037 § Node serving: window-paced pull-through](037-regional-proxy-warming.md#node-serving-window-paced-pull-through)). This covers realized local demand on real paying requests with bounded loss. Cache-miss frequency is not collected as a per-hash demand signal and does not drive acquisition — propagation follows the paid request path.

#### Cache warming is permissionless by default

The cache role is permissionless: any operator may serve any hash it holds a live origin attestation for, and the cache-miss pull-through path used to fulfill an in-flight `cdn/client/v1` `StreamRequest` from a paying customer pulls and warm-caches from any attested upstream, driven by an active paid request rather than any speculative inference. The reactive path is not narrowed by the request's namespace — that is a routing hint, not a serve authorization ([ADR 002 § Hash-to-namespace association](002-content-addressing.md#hash-to-namespace-association)); unwanted content is bounded by the requesting stream's credit ([ADR 037 § Node serving](037-regional-proxy-warming.md#node-serving-window-paced-pull-through), [ADR 003 § Credit Window](003-payments.md#credit-window)) and removed, once held, when its attestation lapses or a followed regional list names its tag ([ADR 011 § Enforcement](011-content-takedown.md#enforcement)).

Serving and discovery share one gate. A node serves and advertises a hash only while it holds a live, valid origin attestation for it ([§ Origin Attestation](#origin-attestation)), so the network serves and spreads only content that a seated origin attests. A publisher not yet vetted in `OriginAssignment` (timelock per [ADR 009](009-governance.md#adr-009-governance-model)) has no seated origin during the wait, so no node serves its content. A hash that no seated origin attests has no DHT record and no serving node. A pin keeps such a hash resident on the node, and the node serves it again once it holds a live attestation ([ADR 040 § Pinning, durable operator-evict, and the open-stream pin stay engine-enforced](040-cache-policy.md#pinning-durable-operator-evict-and-the-open-stream-pin-stay-engine-enforced)).

#### No Discovery Fees

DHT STORE and FIND_VALUE operations carry no protocol-level fee. The incentive to publish STORE records is indirect: advertising that you hold a blob attracts discovery opens, which convert to paid delivery. Charging for DHT operations would create a new attack surface (collect fee, fail to hold) that needs a new enforcement mechanism. All fees remain on delivery.

### Interaction with Existing Protocols

| Mechanism | Interaction with DHT |
|-----------|---------------------|
| `cdn/client/v1` discovery opens | DHT provides candidates; a discovery open confirms live availability and measures latency. The candidate cache (30 s TTL, [ADR 001 § Candidate cache](001-network.md#candidate-cache)) prevents redundant discovery rounds for recently confirmed providers. |
| `cdn/client/v1` | All delivery is paid; DHT affects only how providers are discovered. A node serves a hash only while it holds a live origin attestation for it. Every `ok: true` answer carries that attestation in `StreamResponseExt.origin_attestation` ([§ Origin Attestation](#origin-attestation)). A client ignores the field. |
| Proxy warming ([ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)) | Reactive window-paced pull-through warms a regional copy on real paid demand. STORE-on-commit makes a completed warmed copy discoverable through the normal FIND_VALUE path. |
| Reputation system ([ADR 008](008-reputation.md#adr-008-reputation-system)) | A node publishing a false STORE record fails at the discovery open → reputation penalty → fewer pulling nodes select it. No new enforcement mechanism needed. |
| Cache eviction ([ADR 040](040-cache-policy.md#adr-040-pluggable-cache-admission-and-eviction-policies)) | Nodes stop re-publishing DHT records when a blob is evicted. TTL ensures stale records expire within 1 hour. |
| Client discovery ([ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)) | Clients do not query the DHT. A client picks a node from its peer store or the on-chain registry by measured RTT ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)); the node it picks resolves holders through FIND_VALUE and the origin-directory fallback on its own pull leg. |

### Schema Evolution

`cdn/dht/v1` follows the standard evolution model from [ADR 013](013-schema-evolution.md#adr-013-schema-evolution):

- **Tier 1 — Minor** (new optional trailing fields on existing message types): same ALPN.
- **Tier 2 — Medium** (new optional `DhtMessage` enum variants): same ALPN.
- **Tier 3 — Major** (new mandatory fields or other incompatible changes): new ALPN. The focused ADR for the concrete breaking change defines its migration guarantees.

`DhtMessage` uses a top-level enum consistent with the per-ALPN protocol enum pattern in [ADR 013 — Protocol Enums](013-schema-evolution.md#protocol-enums). `cdn/dht/v1` is a QUIC stream protocol, so a receiver that does not know a variant closes that individual stream with `UNSUPPORTED_MESSAGE` (`0x01`) per [ADR 013 § Unknown variant handling](013-schema-evolution.md#unknown-variant-handling).

A future optional variant is a Tier 2 change — no ALPN bump — when it is a pure optimization with an existing equivalent the publisher can fall back to: the publisher detects receiver support by issuing the new variant and falling back on the `UNSUPPORTED_MESSAGE` stream close. A variant without a fallback path requires an ALPN bump. `BatchStore` / `BatchStoreAck` are not such a case — they ship in `cdn/dht/v1` from the first deployment (every node implements them; see [§ STORE Flow (Cache Event → DHT Publish)](#store-flow-cache-event--dht-publish)), so no publisher ever negotiates their support.

The `coverage` and `attestation` fields on `Provider` / `StoreRequest` / `BatchStoreRequest` likewise ship in `cdn/dht/v1`; every node reads and writes them, so they are not negotiated. On `cdn/client/v1` the coverage bitmap is an unsigned trailing field of `StreamResponseExt`, a Tier 1 addition ([ADR 013 § Tier 1](013-schema-evolution.md#adr-013-schema-evolution)): the 64 MiB discovery-block granularity is a tunable knob, freely changed without an ALPN bump because no signed field or typehash reads it.

### Acceptance Criteria

1. A node in a 30-node network can discover providers for a cached blob in ≤3 FIND_VALUE hops.
2. A node in a 500-node network can discover providers in ≤5 FIND_VALUE hops.
3. A cache event (blob added) generates ≤(K+3) (=23) outgoing STORE messages, not O(N).
4. A stale STORE record (node evicted the blob) expires within TTL (1 hour) with no explicit retraction.
5. A false STORE record (node claims to hold a blob it doesn't) fails at the discovery open; the publishing node incurs a reputation penalty. A record's `coverage` is likewise unverified at STORE time — an inflated bitmap wastes one requester's discovery open against an unserved range and is a reputation matter only.
6. During bootstrap (routing table < k entries), the on-chain origin directory provides the fallback.
7. Content propagation is driven entirely by realized paid demand — reactive cache-miss pull-through per [ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality) plus explicit operator pinning. No FIND_VALUE-query-frequency or per-hash cache-miss-frequency signal is collected or emitted to drive speculative acquisition.
8. An accepted `StoreRequest`'s record TTL is anchored on the receiver's wall-clock at acceptance time (`expiry_us = receive_us + record_ttl_us`), independent of any holder-supplied timestamp.
9. A receiver enforces both a per-publisher record cap (hard reject with `StoreAck { accepted: false }` when at cap) and a per-node global cap (global LRU eviction when at cap and the inserting publisher is below its per-publisher cap). No publisher can force eviction of another publisher's records by exceeding its own cap.
10. `cdn/dht/v1` inbound traffic is bounded by per-peer and global token buckets, charged in that order; rejected requests close the stream with `RATE_LIMITED` and are counted in the `decdn_dht_rate_limit_rejected_{per_peer,global}_total` sibling counters.
11. A `FindValueResponse` containing `closer_nodes` entries whose XOR distance is not strictly less than the responder's own has those entries dropped by the requester; honest entries from the same response are retained.
12. The requester randomizes the surviving provider set before it sends discovery opens; open order is statistically independent of `FindValueResponse.providers` order.
13. NodeIds that refuse a discovery open for hash H with `NotFound` and no block, or with `Declined`, get no new discovery open for H within the negative cache TTL ([ADR 001 § Candidate cache](001-network.md#candidate-cache)). An assigned origin's `NotFound` is the exception: it stays a cold pull-through target.
14. Re-publish time per record is drawn from `uniform(30 min, 50 min)` independently per draw; STORE targets are the K+3 closest nodes in the publisher's routing table. A drain cycle sends a record at most 5 minutes before its drawn time.
15. On cold start, each cached blob's first re-publish time is drawn from `uniform(0, 40 min)` independently per record. A naive single-tick bulk re-publish across all cached blobs at startup is non-conforming.
16. A `BatchStoreRequest` with `n ≤ 192` hashes from publisher P produces a `BatchStoreAck` whose `results` carries one `bool` per request hash, in request order. The batch-level `holder` is checked once against the authenticated QUIC NodeId; the remaining admission decisions (rate limit, per-publisher quota with two-tier eviction, participating-operator check, origin attestation check) are applied per-hash and match those of `n` separate `StoreRequest` RPCs from P.
17. A `BatchStoreRequest` consumes between 1 and `n` tokens from each rate-limit bucket: stage 1 charges 1 token before deserialization; stage 2 charges up to `n - 1` more after reading `n = entries.len()`, bounded by remaining budget. The first `k` admitted entries pass per-entry processing; the remaining `n - k` are marked `false` in the ack without further processing.
18. A `BatchStoreRequest` with `entries.len() > 192` is rejected by closing the stream with `MALFORMED_MESSAGE` (`0x03`); the publisher MUST split larger publish sets across multiple batches.
19. A drain cycle starts only on a tick with at least one due record. It takes every due record. Then it takes the records due within the next 5 minutes, in due order. It stops at the first record that has no receiver or that puts a receiver's set over 32 hashes. A cycle that starts less than 2 seconds after the previous drain cycle takes due records only. The scheduler groups the cycle's hashes by receiver (each hash's K+3 closest nodes). It sends each receiver its set as one or more `BatchStoreRequest`s, split at the 192-hash cap. `BatchStore` / `BatchStoreAck` are part of `cdn/dht/v1`; every node implements them, so there is no per-hash fallback path.
20. A publisher that drops cache-commit events re-derives the set of hashes it advertises and seeds each unscheduled hash with an independent `uniform(0, 40 min)` draw. A hash already scheduled keeps its existing due time and gets no second entry. A drop observed after a re-derivation started causes a further re-derivation. An immediate bulk re-publish on this path is non-conforming.
21. A node publishes a STORE for `H` once it holds ≥1 verified 64 MiB block, not only on `Complete`. The `StoreRequest` / `Provider` / `BatchStoreRequest` carries a `coverage` bitmap at 64 MiB block granularity, and `FindValueResponse` returns `Provider { node, coverage, attestation }` per holder. The `FindValueRequest` carries no range.
22. Every `StreamResponse` carries the node's live coverage bitmap as an unsigned field of `StreamResponseExt`. The signed set `{hash, ok, rate_per_mb, timestamp_us}` does not include it. A cache holder names its whole cached blocks, plus the blocks of a span it serves; an origin-serve-capable node names every block. No contract reads the bitmap.
23. A discovery answer whose `ok` and coverage bitmap disagree for the requested span — `ok: true` with a bitmap that does not cover the span, or `ok: false` with one that does — is malformed: the requester drops it and does not score it. A holder cannot earn by advertising coverage while signing `ok: false`. The empty blob spans zero blocks: its bitmap must be empty, and `ok` alone says whether the node serves it.
24. A partial holder serves any 64 MiB block it has verified over `cdn/client/v1`, and a request for a block it lacks falls to the warm-on-miss origin chain — the serve path is no longer gated on `Complete`.
25. A cache-missing node composes `H` by assigning disjoint blocks across covering partial holders (the [ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1) scheduler on its pull leg), demand-windowed to the serve frontier, warming any uncovered block once from origin; it becomes a full holder only when demand consumes the whole blob.
26. Every `StoreRequest`, `BatchStoreRequest` entry and `Provider` carries an origin attestation. A receiver rejects a record whose attestation names namespace 0, is not live, has a `ttl_sec` outside [3,600, 86,400], does not recover to an operator seated in the attested namespace, or recovers to an operator outside the registered set, with `StoreAck { accepted: false }`. A re-publish keeps whichever valid attestation expires last. A receiver leaves a stored record out of `FindValueResponse.providers` once its attestation expires or its signer loses its seat in the attested namespace.
27. A requester verifies the origin attestation of each provider before it opens a stream to that provider and drops a provider whose attestation is invalid. A requester never pulls from a holder that it found only through a record with an invalid attestation, and it refuses an upstream whose served answer carries no valid attestation when it holds no live attestation of its own for the hash.
28. A node serves and publishes a record for `H` only while it holds a live, valid origin attestation for `H`. A seated origin whose backend holds `H` signs its own; a relay keeps the attestation from its pull leg. Every `ok: true` answer carries the node's attestation in `StreamResponseExt.origin_attestation`.
29. When the DHT gives no usable provider, the requester sends discovery opens to the origins that the returned records' attestations name before it reads the namespace's origin directory. A `namespaceId == 0` request with no valid record fails with `NotFound`.
30. A node refreshes each held attestation from half its lifetime plus a per-hash jitter of up to a quarter of it: from itself when it is a seated origin whose backend holds `H`, else from the DHT records, else from a seated origin of the attested namespace. When the held attestation expires with nothing fresher found, the node stops serving and publishing `H`. It keeps retrying while it holds the blob, and drops the attestation when it no longer holds the blob.
31. A seated origin signs one attestation for `H` in each namespace that an origin root holding `H` lists and that it holds a seat in. The node stores one attestation per hash and namespace, and serves with the live one in the request namespace, else the live one that expires last. A DHT refresh adopts the freshest valid attestation in any namespace.
