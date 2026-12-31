# ADR 022 — Content Discovery at Scale

**Status:** Accepted
**Date:** 2026-04-08

## Context

Content discovery answers: "which nodes currently hold blob H, and which byte ranges of it?" The answer drives both client→node delivery (client picks a node to stream from) and node→node pull-through (a node with a cache miss finds a provider to pull from). A holder that has only some ranges is serving supply too: disjoint ranges compose a blob from several partial holders, so discovery carries coarse coverage ranges, not a possession bool alone.

A **Kademlia-based content DHT** has the right properties for an incentive-driven CDN:

- Nodes publish `(hash → NodeId, coverage)` records **once they hold at least one verified 64 MiB block of a blob**: a voluntary, self-interested advertisement to attract paying clients. No economic incentive exists to publish records for blobs you don't hold (false records attract discovery opens that reveal the lie, degrading reputation and earnings).
- Every record carries an **origin attestation**: a seated origin's signed, expiring statement that it serves the hash in a namespace. Content enters the network only through an origin that governance vetted, and every cached copy traces back to that origin. A node serves a hash only while it holds a live attestation for it.
- **O(log N) lookup**: a querying node contacts ~5 peers to find providers at 1,000 nodes.
- **O(log N) publish cost**: a STORE record is pushed to only the K nodes closest to the hash in keyspace. No global broadcast.
- **A discovery open confirms each candidate**: DHT lookup narrows the candidate set; a voucher-less `cdn/client/v1` discovery open confirms live availability and measures latency before any delivery commitment ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)).

The DHT defined here is a separate content DHT scoped to the registered node set, operating over the `cdn/dht/v1` ALPN on iroh QUIC. It is distinct from iroh's built-in `NodeId → address` lookup ([ADR 001 § Node Discovery (Registry)](001-network.md#node-discovery-registry)).

## Decision

`cdn/dht/v1` is the **primary content discovery mechanism**. The DHT bootstraps from `OperatorRegistry.getParticipatingNodes()`. A freshly started node's first peers are the participating operators in the on-chain registry, and they take part in DHT lookups at once, so there is no separate bootstrap window during which DHT cannot resolve. When a DHT lookup returns no providers, or its providers do not cover every block of the blob, the on-chain origin directory is the deterministic last-resort fallback.

### `cdn/dht/v1` Protocol

#### ALPN and Transport

All DHT messages use the ALPN `cdn/dht/v1` over iroh QUIC, with the framing, frame ceiling, enum discriminants and error codes of [ADR 005 § Serialization](005-protocol.md#serialization). Each request is one bidirectional stream: the requester opens a stream, writes one request, and reads one response. A requester keeps one connection per peer and opens each request as a new stream on it. A receiver closes a connection that carries no stream for 5 seconds before its first request, or for 30 seconds after a request. Between requests, the connection waits in the receiver's idle pool ([ADR 005 § Connection lifetime](005-protocol.md#connection-lifetime)). When the idle pool is full, the receiver closes the connection after the requester acknowledges the response, or after 3 seconds. When the receiver sent no response, it closes the connection at once. A receiver also closes a connection that reaches 256 requests or 5 minutes of age. A requester whose kept connection is closed when it calls dials the peer once more and retries that call. The same iroh endpoint serving `cdn/client/v1` handles DHT connections.

#### Message Types

```rust
/// Top-level DHT protocol enum (one variant per request/response pair)
enum DhtMessage {
    FindValue(FindValueRequest),
    FindValueResponse(FindValueResponse),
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

/// The 64 MiB blocks of the blob that the sender serves (ADR 005 § Coverage consistency).
struct Coverage {
    ranges: Vec<(u64, u64)>, // (start, end) block indices, end exclusive; at most 16 ranges
}

/// A seated origin's signed statement that it serves a hash in a namespace
/// for a bounded time. The record supplies `hash`, so it is not stored.
struct OriginAttestation {
    namespace_id: [u8; 32],  // big-endian uint256; never 0
    timestamp_us: u64,       // the origin's clock when it signed
    ttl_sec: u32,            // lifetime from timestamp_us, in [3,600, 86,400]
    sig: Vec<u8>,            // 65-byte EIP-712 OriginAttestation signature
}

/// A provider record: a holder, the blocks it serves, and the origin
/// attestation for the hash.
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

/// Publish content records from one holder to one receiver: "I serve these
/// ranges of each of these hashes"
struct BatchStoreRequest {
    entries: Vec<(Hash, Coverage, OriginAttestation)>, // 1 to 192 entries; no coverage is empty
    holder: NodeId,          // single holder; checked once vs authenticated QUIC NodeId
}

struct BatchStoreAck {
    results: Vec<bool>,          // per-hash outcome (accepted/rejected) in request order
}

/// Standard Kademlia node lookup, used during routing table bootstrap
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

Each node maintains a Kademlia routing table: **k-buckets** partitioned by XOR distance from the node's own `NodeId` in 256-bit keyspace. NodeIds are already 32-byte ed25519 public keys, so no separate DHT key is needed.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| k (bucket size) | 20 | Standard Kademlia; tolerates churn |
| α (concurrency) | 3 | Parallel lookup RPCs |
| Bucket refresh interval | 1 hour | Keeps routing table fresh |
| Routing table storage | In-memory | Rebuilt via bootstrap on restart |

The routing table holds participating peers only. A node adds a peer to its table only when at least one address that claims the peer's NodeId participates in the current epoch: `OperatorRegistry.isParticipating(operator, epoch)` ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)). This applies to a peer that sends the node a request, to a peer that a `closer_nodes` answer names, and to a bootstrap seed. A NodeId costs nothing, so a table that admitted any peer would let a stream of fresh ids push out every participating entry. A peer can stop participating after it enters the table, through a lapse or an exit. The node does not name such a peer in its `closer_nodes` answers, does not seed a lookup from it and does not publish a record to it. When a bucket is full, the node removes the least recently seen entry that no longer participates or that its lookups skip (see below). If there is no such entry, it removes the least recently seen entry. The node does not ping an entry before it removes it: only a participating peer can enter, so each new entry that pushes one out costs its operator at least one epoch of burn.

**Participation per epoch.** A run starts, and a lapse takes effect, only at an epoch boundary, because each epoch's charge is made at its start ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). A run can also end within an epoch, by `deregisterNode`, `migrate` or a `withdraw` that leaves the deposit short. The node sees that end at its next periodic read of the registry. The node's registry projection reads the participating set again at each epoch boundary. It follows `NodeIdBound(operator, nodeId, boundEpoch)`, so the set holds each participating operator's current NodeId claim. Several operators can claim one NodeId ([ADR 003 § OperatorRegistry and NodeId Claims](003-payments.md#operatorregistry-and-nodeid-claims)). The set holds that NodeId while at least one of its claimants participates. A rebind removes the old NodeId from the set unless another participating operator still claims it. Participation is optional for an origin. An origin that does not participate holds no routing-table slot and is not a STORE receiver ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)).

**Node admission policy.** The projection also keeps each operator's `participatingSince` and the bind epoch of its current NodeId ([ADR 042 § NodeId bind epoch](042-participation-and-capacity-burn.md#nodeid-bind-epoch)). A node may use them in its own admission policy. For example, it may wait some epochs before it admits a newly bound NodeId to its routing table, which makes it harder to place NodeIds close to a known hash. The protocol requires no wait.

A participating peer can be offline. The registry seeds every participating peer into every routing table, and participation does not say whether the node behind it answers. A node bounds the dial of each lookup RPC separately from the RPC itself, and the dial budget is shorter than the lookup's round timeout, so a peer that never answers its handshake costs a lookup one dial budget, not a round. The node then marks that peer in its routing table and its own lookups skip the peer for a cooldown. A lookup seeds itself from the nearest peers that are not skipped, and it does not follow a `closer_nodes` referral to a skipped peer. A peer the node reached only through a referral is marked the same way. The peer stays in the table until a full bucket needs its slot, and the node still names it in `closer_nodes` answers: the skip is local. The skip ends when the cooldown lapses or when the node inserts or refreshes the peer again, which a request from that peer does.

#### Content Records and TTL

Content records are stored in-memory at the K nodes closest to the hash in keyspace.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Record TTL | 1 hour | Bounds stale record lifetime after eviction |
| Re-publish interval | jittered, mean 40 min, range [30 min, 50 min]; a record may go up to 5 min early to batch with others | Re-published while blob is held, before TTL expiry; jitter spreads the targeted-DoS cost on the receiver set across a 20-minute window per record |
| Max providers per hash | 50 | Well above useful redundancy; bounds record size |
| Max records per node | 1,000,000 | ~500 MB memory at max record size; typical records carry one range |
| Max records per publisher (per receiver) | 100,000 | Above the chunk count of a large bundle, so an honest heavy-caching publisher is never rejected |

**Per-publisher quota and eviction.** The two caps compose as follows:

- When publisher P is at its per-publisher cap, the receiver MUST reject each new record from P: its result in the `BatchStoreAck` is `false`. P's further STOREs do not evict P's existing records, and no other publisher's records are evicted on P's behalf.
- When the global cap is reached but P is below its per-publisher cap, the receiver MUST evict the globally-oldest record (by receive time) to make room.

The participating-operator filter is the security boundary against record spam: a publisher must participate to insert at all. The per-publisher cap is a fairness bound on top of it, so one publisher cannot dominate a receiver's store, and global eviction for below-quota inserts keeps the store open to newly participating publishers.

A node **stops re-publishing** when it evicts the blob. Stale records self-expire within TTL; there is no retraction message. **TTL is anchored on the receiver's wall-clock at acceptance time:** the receiver sets `expiry_us = receive_us + record_ttl_us`. `BatchStoreRequest` carries no sender-asserted timestamp, so record lifetime is independent of any clock the holder controls. Each re-publish replaces the stored expiry with one derived from its own `receive_us`. The re-publish also carries the holder's current `coverage`, so a partial holder that has filled more blocks advertises the wider set on its next cycle.

**Coverage in a record is a stale routing hint, never a serve commitment.** It lags the holder's live bitfield by up to one re-publish window. A requester uses it to prune which holders it opens for a range. The authoritative coverage is the one a discovery answer carries ([ADR 005 § Coverage consistency](005-protocol.md#coverage-consistency)). A false positive costs one wasted discovery open, and a false negative one missed candidate.

#### Origin Attestation

A record names a holder. Its origin attestation names the origin that the content came from. The attestation is a seated origin's signed statement: "I serve hash `H` in namespace `n` for `ttl_sec` seconds from `timestamp_us`." The origin signs the EIP-712 type `OriginAttestation(bytes32 hash,uint256 namespaceId,uint64 timestampUs,uint32 ttlSec)` with its operator key. It signs under the `OperatorRegistry` EIP-712 domain, the domain of the `StreamResponse` signature, so the signature binds to one chain and one deployment ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). The type name differs from every other type in that domain, so an attestation never verifies as another message. Nodes check the attestation off-chain. No contract reads it. The record supplies `hash`, so the wire struct does not carry it.

An operator holds an origin seat in namespace `n` when `OriginAssignment.getOrigins(n)` contains it. One origin can hold seats in several namespaces, and one hash can belong to several namespaces. One attestation names one namespace.

**Purpose.** The DHT routes node-to-node pulls, and a participating holder is not a vetted source. Without an attestation, a participating operator can advertise a hash that no origin served. Honest relay nodes then find that operator, pull the hash, cache it and serve it. Content that no vetted origin accepted then spreads on honest operators. With the attestation, a relay pulls only content that a seated origin attests. The attestation expires, so the network stops serving a hash within one TTL after every seated origin stops attesting it. The attestation also tells a requester which origin to ask when a record is stale ([§ FIND_VALUE Flow](#find_value-flow-cache-miss--dht-lookup)).

**Serving rule.** A node serves a hash only while it holds a live, valid attestation for it, in any namespace. The request's `namespace_id` stays a routing hint ([ADR 002 § Hash-to-namespace association](002-content-addressing.md#hash-to-namespace-association)).

- **Cache hit.** A cache hit, whole or a covering partial, with no live attestation gets `Declined`.
- **Own backend.** A seated origin whose own backend holds the hash signs its own attestation on demand (see below). An origin node that holds no seat refuses its own backend content with `Declined`, unless it holds a live attestation for the hash from another origin.
- **Empty blob.** The empty blob has no content to attest or take down. A node serves it with no attestation.
- **Pinned hash.** A pinned hash follows the same rule ([ADR 040](040-cache-policy.md#pinning-durable-operator-evict-and-the-open-stream-pin-stay-engine-enforced)). A pin keeps the blob resident, and the node serves it again once it holds a live attestation.
- **Signed answer.** The node reads its attestation again when it signs an `ok: true` answer, because the open-time check can go stale while the node waits on funding and fill work. With no live attestation at that point, the node answers `Declined`.
- **In flight.** The node checks the rule again before each frame of a delivery. When the attestation expires with no fresher one found, or its signer loses its seat, the node stops the delivery with a stream reset and the QUIC code `NO_ERROR`, as for a takedown ([ADR 011 § Enforcement](011-content-takedown.md#enforcement)).

**Validity.** An attestation is valid for hash `H` at time `now` when all of these are true:

1. `namespaceId != 0`. Namespace 0 holds no seats, so it attests nothing.
2. The verifier rebuilds the typed data from `H` and the attestation fields, and the signature recovers to an Ethereum address.
3. The recovered address holds an origin seat in `namespaceId` in the verifier's seated-origin set.
4. The recovered address is in the verifier's registered set: its `OperatorRegistry` snapshot holds the address as registered. The snapshot reads the row of each seated origin by its address ([ADR 019 § Step 3.2](019-node-onboarding.md#step-32--build-initial-node-view-from-on-chain-registry)). The signer must be registered and seated, and need not participate: an origin registers with no deposit ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)). A seat stays in `OriginAssignment` after its operator leaves, until someone prunes it, so the seat alone does not make an attestation valid.
5. `ttl_sec` is in [3,600 s, 86,400 s].
6. The attestation is live: `now − ttl_sec × 10⁶ < timestamp_us ≤ now + 30 s`, with `now` in microseconds. The skew absorbs clock drift between the origin and the verifier. It also stops an origin from stretching a lifetime past the maximum with a future timestamp.

When an origin loses its seat in a namespace, every attestation that it signed in that namespace becomes invalid at the next seat-set read. When an origin leaves the registered set, every attestation that it signed becomes invalid at the next registry read.

**TTL.** The origin picks the lifetime in its node config: default 43,200 s (12 h), bounds as in rule 5. A seated origin signs its configured TTL into each attestation, so every verifier agrees on the expiry. This needs no network constant and no on-chain parameter. A publisher picks the takedown latency of its content through the TTL that its origins sign.

**Seated-origin set.** Each node keeps the set of `(namespace, operator)` pairs that hold an origin seat. The node pages `OriginAssignment.assignedOrigins` at one pinned block. One call returns up to 256 namespaces, each with its origins. The node reads the whole set again every 10 minutes, and early when a lookup finds no seat, at most once a minute. An attestation that the node already holds causes no early read when its signer loses the seat. The attestation check looks up the seat first, then the registration. The registry snapshot reads an origin with no run only after the seat set holds it. Thus the seat miss of a newly seated origin triggers the early read. An unknown key can cause the same miss, and the limit of one early read a minute bounds its cost. The node reads no event log. The node's origin directory reads its `namespace → operators` view from this set and makes no chain read of its own. The set fails closed: before the first successful read it is empty, and no attestation is valid. After that, a failed refresh keeps the last set.

**How a holder gets an attestation.**

- **Origin.** A seated origin whose own backend holds `H` signs its own attestation on demand. Each origin root lists the namespaces it serves. The origin signs one attestation in each namespace that a root holding `H` lists and that it holds a seat in, in at most 4 namespaces. A miss with a non-zero request namespace reads only the roots that list that namespace. A miss with namespace 0 reads every root ([ADR 037 § Origin-tier pull-through](037-regional-proxy-warming.md#origin-tier-pull-through-ranged-fetch--external-outboard)). The origin stamps `timestamp_us` from its own clock and signs its configured TTL. An origin node that holds no seat signs nothing. When its own backend holds a hash that it cannot attest, it asks for an early seat-set read. A newly seated origin thus attests its content within a minute, if the node's registry view holds its registration. The periodic registry read adds a new registration to that view ([ADR 019 § Chain state reads](019-node-onboarding.md#chain-state-reads)).
- **Relay.** Every `ok: true` `StreamResponse` for a non-empty blob carries the serving node's live attestation in the unsigned `origin_attestation` field, a seated origin's own included. A relay verifies the attestation that each opened upstream offers and holds it (see **Store** below). It puts a live attestation in each record that it publishes for the hash. A relay that holds no live attestation for the hash refuses an upstream whose served answer carries no valid one. It drops that upstream at discovery, before it ranks or pays it. A client ignores the field.

**Store.** A node holds attestations in two places, and serves a hash from either one.

- **Memo.** An attestation that an upstream offers goes into a memo. The memo is in memory only and holds at most 16,384 hashes. When it is full, the node drops the oldest hash. An open costs its sender nothing, so an offer for a hash that is not in the persistent store writes no file.
- **Persistent store.** When the cache stores the first verified bytes of the blob, the hash moves from the memo to the persistent store. Bytes that the node passes on and does not store do not count. The persistent store survives a restart. An attestation that the node signs or that a refresh finds goes there directly. So does an offer for a hash that is there already.

An eviction moves or drops the attestations of the hash:

- **Capacity.** When the node evicts a blob to make room, the hash moves back to the memo and its files go. The node serves the blob until garbage collection removes it. A hash stays in the persistent store when the node's list of its own origin content holds it.
- **Takedown.** When an operator or a notice list evicts a blob, the node drops the attestations from both places. A refresh that runs at that time brings none back.

A node holds at most one attestation per hash and namespace: the valid one that expires last. It holds attestations in at most 4 namespaces per hash. When a fifth one arrives, the node drops the least useful one: an invalid one first, then one that another operator signed, then the one that expires first.

To serve a request, the node takes the live attestation in the request namespace. When the request namespace is 0 or holds no live attestation, it takes the live attestation that expires last across all namespaces. Each `StreamResponse` and each DHT record carries one attestation.

**Refresh.** The node refreshes each hash in the persistent store, not each attestation. A hash that holds no valid attestation is due at once. Otherwise the hash is due from half the lifetime of its valid attestation that expires last, plus a random per-hash jitter of up to a quarter of that lifetime. A refresh asks three sources in order:

1. **Self.** The node's operator holds a seat in a namespace, and an origin root that lists the namespace holds the hash. The node signs a fresh attestation in each such namespace, in at most 4 namespaces.
2. **DHT.** The node runs a FIND_VALUE lookup for the hash and takes the freshest valid attestation in the records, in any namespace. While the hash still holds a valid attestation, the node leaves one that is past half its own lifetime.
3. **Origin.** The node sends a voucher-less discovery open to seated origins. It asks in the namespaces that the last requests for the hash named, at most 4. It then asks in each other namespace that the hash holds an attestation in. In each namespace it asks the attesting origin first, then the namespace's origin directory, at most 3 origins. It does not ask an origin again that gave no answer in this refresh. It keeps the attestation that the served answer carries and cancels the stream. The open costs the origin a response signature and no egress.

A refresh succeeds when it finds an attestation that expires later than the best valid one that the hash holds. When the hash holds no valid attestation, any valid one is enough. So when governance unseats the origin of one namespace, an origin of another namespace restores the hash. The attestations in the other namespaces stay. Caches mostly refresh from each other through the DHT, so the origin load is about one signature per hash per refresh period, not one per cache.

A refresh runs only while the node holds the blob: at least one verified byte in its cache, or an entry in the list of its own origin content. The list has the files of a file origin and the pinned hashes of an object-store or HTTP origin. When the node holds neither, the hash leaves the persistent store as for a capacity eviction. A cache store that the node cannot read is no proof that the blob is gone.

At most one refresh of a hash starts in 10 minutes, and a failed refresh runs again after that time. A node that starts cannot ask other nodes until its payment pool is ready. It puts off a refresh that needs them, and does not count it as failed. While a hash holds no valid attestation, the node answers `Declined` and publishes no record for it. It keeps retrying while it holds the blob, so the hash serves again when an origin attests it again.

**Refresh queue.** Each node runs at most 8 refreshes at a time. The next hash starts when one ends, so a slow source holds back one refresh and no other hash. The order is:

1. Hashes that a client request or the node's own publish asked for and that hold no valid attestation. They take at most 4 of the 8 places while other hashes wait.
2. Hashes that hold a valid attestation, the soonest to expire first.
3. Hashes that hold no valid attestation.

While the node's seated-origin set or registered set is empty, no attestation is valid, and that says nothing about the hashes. The node then refreshes nothing, and logs a warning.

**Consequences.**

- **Takedown latency.** When every seated origin stops attesting a hash, the network stops serving it within the attesting origin's TTL (at most 24 h).
- **Unseating.** When governance removes an origin's seat, its attestations in that namespace become invalid at each node's next seat-set read.
- **Origin liveness.** A hash stays available only while some seated origin of its namespace signs within one TTL. A publisher that wants resilience seats more than one origin.

**Accountability.** An origin signs `ok: true` on each serve, and that signature attributes the serve to its operator key ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). Governance can unseat an origin that sources unlawful content, and un-vet its publisher ([ADR 011 § Hash evasion](011-content-takedown.md#hash-evasion)).

**Who checks.**

- **Requester.** The requester checks the attestation of each provider before it opens a stream to that provider ([§ Lookup integrity](#find_value-flow-cache-miss--dht-lookup)). It checks the attestation in each served answer before it ranks or pays the upstream. These checks protect the requester itself, so a receiver that stores invalid records cannot defeat them.
- **Receiver.** The receiver checks the attestation before it stores a record ([§ STORE Flow](#store-flow-cache-event--dht-publish)). It rejects an expired, out-of-bounds or unseated attestation. This check bounds record spam. A re-publish keeps whichever valid attestation expires last. A receiver leaves a record out of `FindValueResponse.providers` when the record's attestation expired or its signer lost its seat in the attested namespace.

#### STORE Flow (Cache Event → DHT Publish)

**Origin-held list.** A node with an origin backend keeps a list of the blobs that the backend holds. The list has the blobs that a filesystem origin root lists, and the pinned hashes that any origin root holds. The node serves every block of a blob on the list from its backend, so it publishes a record that covers every block, whether the blob is in its cache or not. The node does not list the objects of an S3 or HTTP origin. For an object of such an origin that is not pinned, the node publishes only the blocks that its cache holds.

When a node verifies its first 64 MiB block of blob H (on any verified partial, not only on `Complete`), or its origin-held list names H, and the node holds a live, valid origin attestation for H:

1. Identify the K+3 closest nodes to H from the local routing table. The three positions beyond K are overflow targets: an attacker who forces record expiry by suppressing receivers must take down K+3 hosts rather than K.
2. Send each of them the entry `(H, coverage, attestation)` in a `BatchStoreRequest` with `holder: self.node_id`. `coverage` names the blocks of H that the holder serves now, and `attestation` is the origin attestation that the holder stores for H. A holder that serves no block of H sends no entry for it.
3. Schedule the next re-publish at `T + uniform(30 min, 50 min)`, where `T` is the time the publisher last sent this record. The jitter is drawn independently per record, so the next re-publish window for a hash is not predictable from outside the publisher.

**Re-publish.** Re-publish repeats steps 1-3 with a fresh draw. A missed slot (for example, local downtime) fires at the next scheduler tick and is not back-filled. Each re-publish carries the attestation that the holder holds at that time. A holder whose attestation expired publishes nothing for the hash. A publisher may send a record up to 5 minutes before its drawn time to batch it with other records for the same receiver. While the publisher has no backlog, the refresh gap of a record therefore stays between 25 and 50 minutes, inside the 1-hour TTL.

**Drain cycle.** The publisher sends records in drain cycles. A cycle takes the due records in due order, groups them by receiver, and sends each receiver one batch. A hash that no receiver has accepted yet is a new hash. A new hash is due at once when a cache event names it, and new hashes go ahead of the due records. While a re-publish is overdue, new hashes take at most 16 of the 32 records that one cycle sends one receiver. The re-publishes keep the other 16, so a steady stream of new hashes does not stop them. Two rules hold every cycle inside the receiver's rate limit ([§ DHT Rate Limiting](#dht-rate-limiting)):

- One cycle sends one receiver at most 32 records. A full batch costs 32 tokens, below the per-peer burst of 40.
- Two cycles are 2 seconds apart, less a small tolerance for the publisher's timer. The default refill returns the 32 tokens in that time. The publisher applies this gap when it takes the records of a cycle, and again when it sends the batches. A cycle that builds its records slowly therefore does not send together with the next cycle.

The first due record that has a full receiver ends the cycle. That record and each later record stay due, and the next cycle starts with them. The order of due records therefore does not change, and each cycle of a backlog takes at least 32 records. The publisher does not wait for the answers to one cycle before it starts the next cycle, so a receiver that does not answer delays no other receiver.

**Retry.** A record that no receiver accepted does not wait for its next re-publish. The publisher makes it due again after 1 to 2 minutes. Each further refusal in a row doubles this delay. After 5 retries, the record waits for its ordinary re-publish. A cache event for the hash puts it ahead of the due records again. A record that at least one receiver accepted is not retried.

**Publish capacity.** The two rules let one publisher send one receiver 16 records per second. In a network with at most 23 other nodes, every record goes to every node, so 16 records per second is the limit of the publisher. At the mean interval of 40 minutes, this limit is about 38,000 blobs. A publisher with more blobs runs late. Up to about 57,000 blobs, it still refreshes each record inside the 1-hour TTL. With more blobs, records expire before their refresh, and lookups do not find those blobs until the next refresh. In a larger network, each receiver gets a share of the records, and the limit grows with the number of nodes. The publisher exports how late it runs as `decdn_dht_republish_lag_seconds`, and it logs a warning when a record waits 10 minutes or more.

**Batched STORE.** `BatchStoreRequest { entries, holder }` is the only message that publishes a record. A publisher with one record for a receiver sends a batch of one entry. The receiver checks `holder == authenticated QUIC NodeId` once for the batch and applies the other admission rules per hash: the per-publisher quota with two-tier eviction, the participating-operator check, the origin attestation check and the rate limit. The reply is `BatchStoreAck { results }` with per-hash outcomes in request order. Receiver-anchored TTL uses one `receive_us` for the batch.

A batch holds at most 192 entries. A full entry is at most 338 bytes: a hash, a coverage of at most 193 bytes and an attestation of at most 113 bytes on the wire. A full batch is therefore at most 64,931 bytes, inside `MAX_DHT_FRAME`. A receiver closes the stream of a batch with more than 192 entries with `MALFORMED_MESSAGE`. One publisher sends one receiver at most 32 entries in a batch (see **Drain cycle** above).

A coverage is a sorted list of block ranges. A whole blob is one range at any size, so a node can advertise a blob of any size, in whole or in part. The list has at most 16 ranges. Each range starts after the end of the range before it, with at least one block between them, and no range is empty. No range ends past block 2^38, the block count of the largest blob that a 64-bit size can state. A full list is therefore at most 193 bytes. The receiver rejects a list that breaks one of these rules as `MALFORMED_MESSAGE`. A holder that has more than 16 ranges of blocks advertises the 16 largest. It then claims less than it holds, which is safe: a requester can miss a range, but it does not ask for a block that the holder does not have. The list carries no block count, so a receiver ignores the blocks past the end of the blob.

The receiving node MUST reject a batch whose `holder` does not equal the authenticated NodeId of the inbound QUIC connection. It closes the stream of that batch with `MALFORMED_MESSAGE`. iroh's QUIC handshake authenticates the connection against that key, so the equality check binds the record to its holder without a per-record signature. This holds because only the holder publishes its records, directly to the K-closest nodes. The receiver MUST also verify that `holder` is in its cached participating set for the current epoch ([ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow)), and reject every record of a publisher outside it: each result in the `BatchStoreAck` is `false`. An address that claims a NodeId without its key cannot open a connection as that NodeId, so it cannot store under it. The receiver MUST also verify the record's origin attestation ([§ Origin Attestation](#origin-attestation)) and reject a record with an invalid attestation. The attestation is a seated origin's statement about the hash, so it stays valid when a holder other than the origin carries it. Receivers do **not** verify that the holder has the blob or that its `coverage` is accurate: that is the discovery open's job. A false STORE fails at the discovery open, and an inflated `coverage` wastes one requester's open, a reputation matter ([ADR 008](008-reputation.md#adr-008-reputation-system)). "Publisher" in this ADR means a node that publishes a DHT record. It is distinct from the on-chain content publisher ([ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces)).

#### DHT Rate Limiting

`cdn/dht/v1` inbound requests pass one token bucket for each peer **before** any routing-table lookup, quota check or response serialization. The limiter follows the same model as the `cdn/client/v1` limiter ([ADR 005 § Request rate limiting](005-protocol.md#request-rate-limiting)): the key is the source iroh `NodeId` on the QUIC connection. No bucket is shared between peers, because a `NodeId` is free and a few peers can drain a shared bucket. A peer that rotates its `NodeId` pays one handshake for each new burst. The default refill is 20 requests/sec and the default burst is 40. When the bucket is empty, the node closes the stream with `RATE_LIMITED`.

Each admitted `FindValueRequest` or `FindNodeRequest` costs one token, whatever its contents. Any QUIC client can open a `cdn/dht/v1` connection, and FIND_VALUE and FIND_NODE require no participation, so the limit fires before any work. A request is cheap (`FindValueRequest` is 65 bytes) and its response is expensive (a k-bucket walk and K closer-node entries), which makes unlimited DHT flooding economical.

**Batch token accounting.** A `BatchStoreRequest` of `n` entries costs between 1 and `n` tokens. The frame costs 1 token before the receiver decodes the body. The receiver then checks the batch `holder` and charges up to `n − 1` more tokens, bounded by the remaining tokens of the peer. The first `k` entries that the tokens cover go through per-entry admission. The rest are `false` in the ack. The publisher does not send a refused record again at once. If another receiver accepted the record, the publisher sends it to all K+3 receivers at the next re-publish. If no receiver accepted it, the publisher retries it after a delay (see **Retry** in [§ STORE Flow](#store-flow-cache-event--dht-publish)). A batch of `n` entries therefore does the same work per second as `n` batches of one entry. A rate-limited STORE consumes no quota slot.

#### FIND_VALUE Flow (Cache Miss → DHT Lookup)

When a node gets a cache miss for hash H and the candidate cache has no valid entry:

1. Read the node's own record store. A node that is among the closest nodes to H receives records for H, and no other node names them to it. The node's own live records start the provider set, and the lookup integrity invariants below apply to them. Then check the local routing table for the α (=3) closest nodes to H.
2. Send parallel `FindValueRequest { hash: H }` to all α nodes.
3. Iterate: each responder returns known providers (each a `Provider { node, coverage, attestation }`) or closer nodes (standard iterative Kademlia). Apply the lookup-integrity filters below to each response before incorporating it into the candidate set.
4. Continue until the lookup has K providers or converges (no closer nodes returned), for 4 rounds at most. A record goes to K+3 nodes and a round asks α of them, so a lookup can converge before it reaches a node that has the record. If the lookup converges before round 4 and no other node named a provider, the node asks up to 3α (=9) of the nearest nodes that it did not ask, in parallel, as one last round. It then stops, whatever they return. An attestation refresh ([§ Origin Attestation](#origin-attestation)) does not run this last round. The `FindValueRequest` carries no range: the query is hash-level, and coverage is response-side only. A requester seeking a specific range MAY drop providers whose (stale) `coverage` shows no overlap with it before the discovery opens; a requester composing a whole blob keeps them all.
5. Randomize the surviving provider set, then send each provider a discovery open (`cdn/client/v1`, no voucher) to confirm live availability, measure latency, and read the holder's **fresh** coverage.
6. Order the providers by unified node selection score ([ADR 001](001-network.md#node-selection-algorithm)) and give them to one acquire loop, which assigns disjoint ranges across the covering providers ([ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1)). A blob with one provider gets a lane set of size one. Deliver via `cdn/client/v1`.

**Lookup integrity.** Four requester-side invariants govern lookup result acceptance. The first three apply in order to each `FindValueResponse`. The fourth applies to each provider before the requester opens a stream to it:

1. **XOR distance check on `closer_nodes`.** The requester MUST drop any `closer_nodes` entry whose XOR distance to the target hash is not strictly less than the responder's own. A responder that returns "closer" nodes that are not in fact closer is attempting to redirect the lookup; honest Kademlia responders never produce such entries. Offending entries are dropped without affecting honest entries from the same response.
2. **Participating-operator filter on `closer_nodes` and `providers`.** The requester MUST filter both fields against its cached participating-operator set for the current epoch ([ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) registry cache). It silently drops a NodeId that does not participate. Such an entry is either responder misbehavior or stale state on the responder's side.
3. **Negative candidate cache consultation on `providers`.** The requester MUST consult the negative candidate cache ([ADR 001 § Candidate cache](001-network.md#candidate-cache)) and drop any `(NodeId, H)` pair present. This bounds the cost of false-STORE publishers at the K-closest receivers to one refused open per requester per cache window.
4. **Origin attestation on `providers`.** The requester MUST verify a provider's origin attestation ([§ Origin Attestation](#origin-attestation)) before it opens a stream to that provider, and MUST drop a provider whose attestation is invalid. The requester recovers each distinct attestation once per lookup. A valid attestation also names its origin for the fallback below, even when invariant 3 drops its provider. A receiver that stores records with invalid attestations therefore cannot make the requester pull from their holders.

After the first three filters, the requester MUST randomize the order of the surviving provider set before it sends the discovery opens. The wire protocol cannot enforce honest ordering on the response side, and a modified responder can promote attacker-controlled NodeIds to bias selection. Randomization on the requester is the defense against ordering manipulation.

**Fallback:** if DHT returns no providers (or all returned providers are filtered out by the lookup-integrity checks), the requester falls back to origins, in this order:

1. **Attesting origins.** Each record with a valid attestation names the seated origin that signed it. The requester maps each signer to its NodeId through `OperatorRegistry.nodeIdOf` and sends those origins discovery opens. A record that invariant 3 or the requester exclusion below removed still names its origin. So a stale record still routes the requester to the origin that the content came from.
2. **Origin directory.** For a `namespaceId != 0` request, the requester reads the namespace's on-chain origin directory (below).

A node that runs the lookup for a request from another node also drops that requesting node from the DHT answer before this test ([ADR 037 § Node serving](037-regional-proxy-warming.md#node-serving-window-paced-pull-through)), so an answer that names only the requester falls back to the origins. If no origin answers either, the blob is not available in the network.

**Partial-coverage fallback:** a DHT answer can name only partial holders. This rule applies to the ranged pull leg ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). During the discovery round, the requester tracks the union of the answered holders' coverage. The largest proven blob size sets the block count, and only blocks below it count. A holder that serves the span proves the size in its answer. A partial holder that does not hold the span refuses with `NotFound`, proves no size, and names the blocks it holds ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). Its blocks still count once some holder proves the size. If the union does not cover every block after the discovery round, the requester takes the origin candidates of the fallback above. It opens the origin candidates that the discovery round did not already open, until the union covers every block. An origin serves every block, so its answer normally closes the union. Each round opens at most the node's configured open fan-out, so this fallback at most doubles the opens of one miss. The requester applies the same test to a candidate-cache hit on the ranged pull leg: a cached set that does not cover every block counts as a cache miss, and the requester runs a fresh lookup and discovery round.

**Assigned origins:** an assigned origin (one that an attestation or the origin directory names) answers a discovery open from its backend as a holder, for any requester, because serving its own backend is not a miss path ([ADR 005 § Pull-through](005-protocol.md#pull-through)). The requesting node is a participating operator, so no other node runs a miss path for it: a `NotFound` from an origin means the origin lacks the blob.

**Refusal before commit:** after the header handshake, the requester knows the blob size, which the upstream's size proof proves ([ADR 005 § Bounded byte ranges](005-protocol.md#bounded-byte-ranges)). Before it sends `ok: true` to its own client, it checks that its candidates cover every block of the range that it must pull, up to `max_blob_size` plus one chunk group from the offset of the pull. It judges each candidate's coverage against the proven size. If a block has no candidate, the requester refuses the request with `NotFound`. The client can then fail over to another node. It does not get a stream that ends short after `ok: true`.

**Origin discovery.** A requester that prefers an origin for a hash has two sources. The first is the DHT: every record's attestation names the seated origin that attests the hash. The second is the namespace: when the request carries a non-zero `namespaceId`, any active operator in `OriginAssignment.getOrigins(namespaceId)` is a candidate origin for the whole namespace. There is no on-chain hash→namespace lookup. A request with `namespaceId == 0` does not name its namespace, and the attesting origins are then its only origin source ([ADR 002 § Retrieval by namespace](002-content-addressing.md#retrieval-by-namespace)). Both sources are routing signals only ([ADR 002 § Hash-to-namespace association](002-content-addressing.md#hash-to-namespace-association)).

For a `namespaceId != 0` request, the on-chain origin set is the directory of last resort if the DHT and its attesting origins give no provider, or only providers that do not cover every block: the operators that `OriginAssignment.getOrigins(namespaceId)` returns ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)). The requester resolves the directory from state that it already holds, and makes no chain read for a lookup. It takes the namespace's operators from the seated-origin set ([§ Origin Attestation](#origin-attestation)). It maps each operator to its NodeId through its `OperatorRegistry` snapshot ([ADR 016 § Off-Chain Read API](016-contract-interactions.md#off-chain-read-api-client--node-bootstrap)). It keeps the NodeIds that the snapshot holds as registered, and sends those NodeIds discovery opens directly. An origin that participates publishes its own records, so for its content this fallback is a recovery path during DHT churn or bootstrap. An origin that does not participate publishes no record. Until a participating node holds a block of the blob and publishes a record for it, this directory is the only route to that origin. A `namespaceId == 0` request has no directory: a hash with no valid record fails with `NotFound`. The origin directory fails closed: before the first successful read of the seated-origin set, or with the `OriginAssignment` / `PublisherRegistry` addresses unconfigured, it is empty, so the fallback finds no origin and never routes to a wrong one. A failed refresh keeps the last set.

### Range-keyed partial-holder discovery

A holder that has only some 64 MiB blocks of `H` is serving supply: disjoint blocks compose the blob from several partial holders, so serve load and revenue spread across the population instead of onto full holders. Two discovery surfaces carry coverage, split by volatility.

**DHT record: stale routing hint.** The provider record carries the holder's `coverage` ([§ Content Records and TTL](#content-records-and-ttl)). It is node-facing and refreshed at most once per re-publish window, so a requester uses it only to prune which holders it opens for a wanted range.

**Discovery answer: fresh authority.** Every `StreamResponse` carries the holder's live coverage as an unsigned field, and the requester checks it against the signed `ok` before it commits a lane ([ADR 005 § Coverage consistency](005-protocol.md#coverage-consistency)).

**Partial holders serve their ranges.** A holder serves any verified range it holds from cache over the `cdn/client/v1` bao verified-range path ([ADR 038](038-bao-verified-range-streaming.md#adr-038-bao-verified-range-streaming-on-cdnclientv1)). Serving is range-granular (16 KiB bao chunk groups); only discovery is quantized to 64 MiB blocks, so a holder can serve finer than it advertises. A request for a range it does not hold falls to the warm-on-miss chain ([ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)).

**Node assembly.** On a cache miss, a node discovers partial holders via `FIND_VALUE`, confirms coverage by discovery open, and composes the blob by assigning disjoint blocks across covering holders: the [ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1) scheduler on the node's own pull leg. The assembly is **demand-windowed**: the node fills only within the serve frontier's credit window, so it becomes a full holder exactly when the client consumes the whole blob and otherwise holds the demanded prefix. A block no holder covers is warmed once from origin, and the warmer's new partial coverage becomes discoverable supply for the next requester.

#### Bootstrap

On node startup:

1. Build initial routing table from the on-chain registry's participating set for the current epoch (the same source nodes build their peer view from in [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow)).
2. Issue `FindNode(self.node_id)` to initial peers: the standard Kademlia self-lookup that populates k-buckets.

Step 2 runs only while the node participates. A receiver answers a `FindNode` from a node outside the participating set. It does not add that node to its routing table. It refuses the `BatchStore` of that node. Upkeep traffic from that node therefore does not make other nodes learn it, and it costs the receivers work. The node accepts a cost too. No peer adds it, so no inbound traffic refreshes its routing table. Its table keeps the participants of step 1 and learns no participant that joins later. Its `FindValue` lookups start from that table. A node that does not participate does step 1. It sends no self-lookup, no `BatchStore` and no bucket refresh. It reads its own participation every 30 seconds. When it joins, it runs the self-lookup. If a self-lookup reaches no peer, the node runs it again 30 seconds later. The node does not need a restart. Its `BatchStore` traffic starts at the next scheduled re-publish of each held blob. Its bucket refresh starts at the next hourly tick. When the node leaves the participating set, its upkeep traffic stops. The node does `FindValue` lookups on a cache miss whether or not it participates.

The registry-seeded peer list participates in DHT lookups immediately, so there is no separate bootstrap window during which content discovery is unavailable. If a `FindValue` lookup returns no providers before k-buckets are populated, the on-chain origin directory provides the fallback.

**Cold-start re-publish scheduling.** A node that holds C cached blobs at startup MUST draw the first re-publish of each blob from `uniform(0, 40 min)`, independently per record. The window matches the steady-state mean cycle, so the bootstrap rate equals the steady-state rate. Later re-publishes use the standard `uniform(30 min, 50 min)` interval. A bulk re-publish of every cached blob at once is non-conforming: it issues `C × (K+3)` STOREs in one window and saturates the per-peer rate limit at every receiver. A publisher that loses cache-commit events re-derives the set of hashes it advertises and seeds each unscheduled hash with the same cold-start draw.

### DHT Bandwidth Analysis

STORE re-publish dominates DHT bandwidth, and it scales with the number of cached blobs per node, not with the number of nodes: each STORE goes to K+3 receivers whatever the network size. The cold-start jitter above is required, because it is what spreads a restarting node's records at the steady-state rate instead of one burst.

### Popularity Signals and Market Dynamics

Content propagates only on realized, paid demand. A node that gets a cache miss serves it by window-paced pull-through and warms its cache as a paid side effect of delivery ([ADR 037 § Node serving](037-regional-proxy-warming.md#node-serving-window-paced-pull-through)). Nodes do not acquire content ahead of a paying request, and no node collects lookup or miss frequency as a demand signal. The request namespace does not narrow this path ([ADR 005 § Namespace routing](005-protocol.md#namespace-routing)); the requesting stream's credit bounds what a node pulls.

DHT STORE and FIND_VALUE carry no protocol-level fee. The incentive to publish is indirect: a record attracts discovery opens, which convert to paid delivery. A fee on DHT operations would create a new attack surface (collect the fee, fail to hold) that needs a new enforcement mechanism. All fees stay on delivery.
