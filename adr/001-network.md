# ADR 001: Network Topology and Peer Mesh

**Date:** 2026-03-28
**Status:** Accepted

## Context

The CDN has two participant roles. **Nodes** (providers) cache and serve content close to clients. Some have an origin backend (S3, NFS, local disk) that makes them the canonical source for specific content; others are pure caches. **Clients** consume content. No external origin URL exists; the network is fully self-contained.

Two questions are in scope:

1. How do nodes discover each other and learn what content each holds?
2. How does a node resolve a cache miss?

## Decision

All participating nodes form a flat peer mesh with no fixed routing hierarchy. Node discovery is the on-chain `OperatorRegistry` active set ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). Content discovery uses `cdn/dht/v1` (a lightweight Kademlia subset, see [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)), with the on-chain origin directory as the deterministic fallback when the DHT returns no providers, or when the holders that answer discovery opens do not cover every block of the blob:

```mermaid
graph TD
    REG["OperatorRegistry<br/>active set"]
    REG -->|bootstrap + watch events| RT["DHT routing table<br/>+ operator -> region map"]

    RT -->|cache miss| DHT["cdn/dht/v1<br/>FIND_VALUE for hash"]
    DHT -->|providers found| OPEN["cdn/client/v1<br/>discovery open (no voucher)"]
    DHT -->|no providers| DIR["On-chain origin directory<br/>(ADR 022 last-resort fallback)"]
    OPEN -->|ok: true| SELECT["Select best by unified selection score"]
    OPEN -->|holders do not cover<br/>every block| DIR
    DIR -->|provider found| OPEN
    DIR -->|no provider found| MISS["No Known Provider<br/>(serve from local origin if configured,<br/>otherwise reject)"]
```

### Node Discovery (Registry)

A node discovers its peers from the on-chain `OperatorRegistry` active set: the registered operators that participate in the current epoch. The node reads the active set at startup. It keeps the set fresh by reading `getParticipatingNodes` again on a fixed interval and at each epoch boundary ([ADR 019 § Chain state reads](019-node-onboarding.md#chain-state-reads)). The same active set seeds the `cdn/dht/v1` routing table ([ADR 022 § Routing Table](022-content-discovery.md#routing-table)). The `getParticipatingNodes` list holds only operators with a run, so a registration with no deposit does not make the read longer. The node reads the row of each seated origin by its address ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). The registry contract surface is [ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry).

Node identity is the iroh `NodeId` (an ed25519 public key). A node dials any peer by its `NodeId`. The registry supplies each active operator's `NodeId` claim and its reachable transport addresses (`multiaddrs`). The operator sets the addresses at registration and updates them on-chain ([ADR 019 § NAT and Multiaddr Handling](019-node-onboarding.md#nat-and-multiaddr-handling)). The dialer gives these addresses to iroh as direct-address hints, so each dial by bare `NodeId` gets them.

iroh also runs its own `NodeId → address` lookup. Each node publishes a signed pkarr record with its relay URL and its globally routable addresses. The record omits private, loopback, link-local and shared (CGNAT) addresses. iroh updates the record when the node's address changes. A peer with no registry address, or with a stale one, is therefore still dialable by `NodeId`. By default a node uses the public n0 pkarr publisher and DNS lookup. An operator can replace them with its own pkarr relay, its own DNS origin or a static peer list. A static peer list lets a network run with no n0 infrastructure. The relay choice is separate from the lookup choice.

iroh races all paths to the peer. A peer with a reachable address connects directly, with no relay. The relay path stays as the fallback for a peer behind NAT. A self-attested address never gates a dial: it is one path among several, so a stale or wrong address loses the race but never fails the connection.

The active set is the sole membership source. A node checks it before it initiates a paid pull (see Content Discovery), and the `cdn/dht/v1` STORE path admits records only from a participating `NodeId` ([ADR 022 § STORE Flow](022-content-discovery.md#store-flow-cache-event--dht-publish)). A `NodeDeregistered` event removes the peer from the local view in the same handler that updates the cached active set.

A NodeId claim needs no on-chain key proof. A claimant without the NodeId key gets no traffic, no payment and no DHT record under that NodeId, because the iroh handshake authenticates the key and requesters pay the recovered `operator_sig` signer ([ADR 003 § OperatorRegistry and NodeId Claims](003-payments.md#operatorregistry-and-nodeid-claims)).

### Node Region Metadata

Each operator declares a region: an ISO 3166-1 alpha-2 country code. The region belongs to the operator, not to a NodeId. It sits in the operator's `OperatorRegistry` row with its multiaddrs and its NodeId claim. The operator sets it at registration as `regionHint` and changes it with `updateRegion` ([ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry)). Several operators can claim one NodeId, so a NodeId has no single region. The registry refresh resolves the rows into an `operator address → region` map. Each use of the region reads one operator's row, so a row that claims another operator's NodeId does not change that operator's region.

**The region is self-attested.** The protocol accepts it at face value. No oracle, IP-geolocation check or third-party attestation verifies it. The contract checks only its length.

**The region is load-bearing in one place.** A node follows the regional notice list of its own declared region ([ADR 011 § Followed regions](011-content-takedown.md#followed-regions)). The node reads its own region at each notice-list poll, so a region change moves it to the new region's list at its next poll.

**Elsewhere the region is information, never a ranking signal.** Ranking uses measured RTT ([§ Node Selection Algorithm](#node-selection-algorithm)). A false region therefore gains no rank, and no penalty applies to it: a latency penalty would count the same RTT a second time. The region has these other uses:

- **Client probe order.** A client in a known region opens rows of its own region first when it samples candidates ([ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)). A false region gains at most a probe, because the open measures the RTT and the RTT ranks the node.
- **Client region allowlist.** A user can restrict discovery to rows that declare listed regions. The filter reads declared values and does not verify them.
- **Geo-diversity tie-break.** A pulling node breaks a ranking tie toward operators of different regions. It reads the region of the operator that the signed answer recovers to.
- **Metrics.** A node counts participating operators per declared region.

**Misdeclaration is operator legal exposure, not a protocol offense.** Regional notice lists are a compliance affordance for honest operators. They do not enforce against dishonest ones. A false region takes the node out of the real region's list, and the protocol does not prevent this: it has no ground truth to measure against. An operator who misreports its region stays subject to the content law of its physical jurisdiction. Courts reach the operator through its TOKEN deposit, its registered Ethereum address and its registered multiaddrs. Discovery publishes the node's direct addresses, so a third party can geolocate them for evidence that a declared region is false. Documentation calls a region declared or self-attested, never verified.

### Content Discovery (DHT + Discovery Open)

Content discovery uses `cdn/dht/v1` as the primary mechanism. The full iterative `FindValueRequest` flow, origin-directory fallback, and bootstrap behavior are specified in [ADR 022 § FIND_VALUE Flow (Cache Miss → DHT Lookup)](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup). After the DHT lookup, the node sends a discovery open to each candidate: a `cdn/client/v1` stream that carries no voucher ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). The signed answer confirms live availability, states the quote and proves the size before any paid pull. This ADR owns two pieces layered on top of that flow: the candidate cache and the open-response collection window.

#### Candidate cache

A short-lived LRU cache holds `hash → Vec<(NodeId, rate_per_mb, rtt)>` entries, TTL 30 seconds, max 1024 entries. Each provider in an entry also keeps the unsigned coverage and the proven size of its answer, so a cache-hit candidate can still be range-planned. Each hash entry retains at most 10 responses (top 10 by selection score). The cache keeps no signature: a structure that speeds up the next request does not hold the signed statements of other nodes. On a cache miss the requester checks the candidate cache first; if a valid entry exists, it skips the DHT lookup and the discovery fan-out and goes straight to selection. Selection reads reputation live, not from the entry. On the ranged pull leg, an entry whose providers do not cover every block of the blob is not valid, and the requester runs a fresh DHT lookup and discovery round ([ADR 022 § FIND_VALUE Flow](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup)). On a cache hit, the pull opens a stream on the selected provider. If that provider refuses, the requester tries the next-best cached provider; if all fail, it runs a fresh DHT lookup and discovery round.

**The TTL is 30 seconds because a stale entry is cheap.** A hit skips only the DHT lookup and the discovery fan-out. The paid open re-verifies the quote, the proven size and the coverage before the requester pays a voucher, so a stale entry costs at most one open. The same TTL is the short suppression of a `(NodeId, hash)` pair after a shed, a timestamp refusal or a quote above the ceiling, so the positive and the negative view of a peer age on one clock.

**Negative candidate cache.** A second LRU cache holds `(NodeId, hash)` keys, with TTL 5 minutes and max 1024 entries. A key enters when the NodeId answers a discovery open for the hash with a signed `NotFound` that names no held block, or with `Declined`. Before it opens a stream to a NodeId returned in a DHT FIND_VALUE response ([ADR 022 § FIND_VALUE Flow](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup)), the requester drops any `(NodeId, hash)` pair present. A publisher that advertises a hash it does not hold is exposed at the discovery open by a single signed refusal, and that exposure stays for 5 minutes against the affected requester. The TTL is longer than the candidate cache because false-STORE results are less time-sensitive than availability snapshots, and shorter than the DHT record TTL (1 hour) so a publisher that acquires the blob during the window can be reached after one cache lifetime.

An assigned origin is an origin that the origin directory or an origin attestation names for the content. It serves the blob from its backend for any requester, so it answers a discovery open as a holder. A peer runs no miss path for a participating node ([ADR 005 § Pull-through](005-protocol.md#pull-through)): a peer that answers `NotFound` with no held block lacks the blob, and is negative-cached.

#### Open response collection

After the DHT FIND_VALUE (per [ADR 022](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup)), open the candidate set concurrently and collect answers as they arrive. Collection stops as soon as the holders that answered together cover the requested range ([ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1)). Otherwise it runs until the **2 s** open ceiling elapses. Because the candidates are opened in parallel, this single ceiling bounds the whole collection phase rather than the sum of per-candidate waits. The early stop keeps a healthy round at the speed of its fastest good answers instead of the ceiling. The ceiling covers one open from start to finish: the wait for a free discovery slot on the connection, 1 s for the dial and 1 s for the exchange. An answer counts when it arrives, with the path RTT that the connection reports then. Each 1 s bound accommodates inter-continental RTTs (for example, London↔Sydney ~250–300 ms). Every open uses the node's shared connection to the upstream, so an upstream that the node already talks to costs no dial, and the exchange is one round trip. Candidates that have not answered by the time the round ends are dropped. A cold holder that is still on the relay answers with its relay RTT ([ADR 005 § Negative](005-protocol.md#negative)).

A discovery open asks for the span that the pull needs: the pull's own range. The open of the candidate that the node pulls from first becomes its first paid leg when the span and the pool match, so the node opens no second stream to that candidate. The node cancels every other open.

Store every holder answer in the candidate cache, then select the best provider using the unified [node selection algorithm](#node-selection-algorithm). Before opening `cdn/client/v1`, verify the selected `node_id` is still active in the registry active set; if not, skip to the next-best provider.

### Node Selection Algorithm

The unified selection score combines price, latency, and reputation into a single comparable value:

```
selection_score = rate_per_mb × rtt_ms × (1 / max(reputation, 0.1)²)
```

Lower is better. `rtt_ms` has a floor of 1 ms in the score. Without the floor, a sub-millisecond RTT makes the score 0 and removes price and reputation from the ranking. A zero quote, which a node gives only to its own peers ([ADR 005 § Quote rules](005-protocol.md#quote-rules)), scores 0 at every RTT, so zero quotes rank among themselves by RTT. Reputation is clamped to a minimum of 0.1 to prevent division by zero. The `reputation²` term amplifies reputation: a node at the neutral 0.5 is 4× more expensive in score terms than a node at 1.0, so a new node competes on price or performance until it accrues reputation ([ADR 008](008-reputation.md#adr-008-reputation-system)).

**Inputs:** `rate_per_mb` comes from the signed `StreamResponse` of the discovery open, and `rtt_ms` is the path RTT of that open ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). `reputation` is the pulling node's own local score for the peer from [ADR 008 § Local Score Calculation](008-reputation.md#local-score-calculation) (a never-interacted peer is treated as the neutral 0.5).

**Reputation is a graded weight, not a veto.** It enters selection only through the `1 / max(reputation, 0.1)²` term above, which caps the worst-case penalty at 100×. There is no pre-scoring minimum-reputation filter: a sufficiently cheap or close node can outrank a poorly-reputed one, and that is intended. [ADR 008](008-reputation.md#adr-008-reputation-system) treats the local score as a subjective preference signal, not admission control. Pool membership is decided by participation and authorization, not by reputation.

A node uses this score on its cache-miss pull leg to pick which waiting candidate takes a free lane. Scores within 1% of each other break ties per [ADR 008 § Tie-Breaking](008-reputation.md#tie-breaking). A client does not compute the score; its ranking is [ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection).

## Consequences

### Positive

- No external infrastructure is reachable: origin-backed nodes completely hide their backends, so no client or node can bypass the payment layer via a direct storage URL.
- All nodes share the same discovery and transport protocols. The cache-only role remains permissionless: any participating operator may pull cached blobs from authorized origins and re-serve them while it holds a live origin attestation for each ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). The origin role is governed: governance vets a publisher wallet in `OriginAssignment`, the vetted publisher seats its own operators, and namespace 0 (content published without a namespace) has no authorized origins. See [ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority) and [ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces).
- Node discovery reads directly from the on-chain registry. Per-node discovery bandwidth is negligible. The operators with a run and the seated origins bound it. The active set is authoritative.
- Content discovery via `cdn/dht/v1` provides targeted O(log N) provider lookup; a discovery open confirms live availability. Stale DHT records self-expire within TTL (1 hour).
- The candidate cache prevents redundant discovery rounds for popular content within a 30-second window.
- Once a node in a region caches a blob, other regional nodes pull from it at competitive rates rather than origin-backed prices, so popular content gets cheaper as it spreads.
- Region attestation adds no external trust root and no external dependency. VPN, anycast, mobile and multi-region operators get no penalty from a geolocation gate that would misclassify them, and an honest operator that moves changes its region in one transaction.

### Negative

- A cold cache miss adds up to 2 s latency (the open collection ceiling) against a pre-built content index lookup. The candidate cache covers repeated lookups within 30 seconds.
- The candidate cache has a staleness window (up to 30 s) where a node may open a stream on a provider that has evicted the blob. The signed answer of that open shows the eviction before any payment, and the node falls back to the next cached provider, then to a fresh DHT lookup and discovery round.
- Regions are unverified. The protocol cannot stop a misdeclaring operator from staying out of its real region's list; the backstop is off-protocol legal exposure. A fleet of rows that declare a client's region gets opened first by that client, but each open measures the real RTT, so the fleet gains probes and no rank. The capacity burn of each participating operator ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)) and the registration transaction of each row bound the fleet.
- Every transfer is paid, so nodes pulling on cache miss incur a cost recouped through subsequent client deliveries: a natural economic barrier to speculative caching.
- Origin-backed nodes are the last line of defense for availability. A client asks the origins of the content's namespace directly when no participating node serves the blob ([ADR 012 § Origin fallback](012-client.md#origin-fallback)). If all authorized origins for a blob go offline or are deregistered, the content becomes unavailable unless cached elsewhere. The protocol does not guarantee a redundancy floor: vetted publishers choose how many operators to seat per namespace via `OriginAssignment` ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)). Content served under namespace 0 has no authorized origins and no redundancy floor; it survives only while cached somewhere.
