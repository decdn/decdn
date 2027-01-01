# ADR 037: Latency-Driven Proxy Warming for Regional Locality

**Status:** Accepted

## Context

Content discovery is keyspace-routed. `cdn/dht/v1` places provider records and routes FIND_VALUE queries by XOR distance from the BLAKE3 hash ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)). Demand is geographic. The two coordinate systems are independent, so a node has no protocol path to learn that nearby clients want content that lives only in a distant region.

The canonical failure: a client near Tokyo requests blob `H` whose only holder is a London origin. Nodes near Tokyo never learn that local clients want `H`, so no nearby copy is made, and every Tokyo client pays inter-continental latency. Neither demand-learning path in [ADR 022 § Popularity Signals](022-content-discovery.md#popularity-signals-and-market-dynamics) surfaces this:

- **FIND_VALUE query frequency** accrues at the K nodes closest to `H` in keyspace. These are geographically uniform-random, so the node that sees the demand is not near the clients that cause it.
- **Local cache-miss serving** happens only on a node that receives a request for `H`. Clients route to the RTT-nearest holder ([§ Client selection policy](#client-selection-policy-latency-driven-proxy-preference)), which is the London origin. Nearby cache nodes never receive the request, so they never cache.

This is a cold-start locality trap: a nearby node cannot earn the traffic for `H` until it holds `H`. The trap clears once one nearby copy exists: that node publishes a DHT STORE ([ADR 022 § STORE Flow](022-content-discovery.md#store-flow-cache-event--dht-publish)), and its low RTT makes it the RTT-nearest pick. The open problem is the first regional copy.

This ADR bootstraps the first copy at selection time, as a side effect of ordinary paid delivery, with no new wire surface.

## Decision

A client that finds only distant holders for a cache miss routes its paid `cdn/client/v1` request through a nearby participating node that does not yet hold the blob. That node fills the request by window-paced cache-miss pull-through, serves the client while it caches the blob, and becomes the first regional copy. The mechanism has a client-side selection policy and a node-side serving behavior. Neither changes the wire format.

### Client selection policy: latency-driven proxy preference

On a cache miss for hash `H`, the client takes its candidates from its peer store or the on-chain registry ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). It assesses their RTT from its RTT map, or by discovery opens when it wants fresh RTT or price ([§ Discovery-open roles](#discovery-open-roles-client-optional-node-to-node-load-bearing)). It then applies a proxy-warming pre-step:

- **Trigger.** Proxy warming engages only when the best holder's RTT exceeds `proxy_warming.rtt_threshold_ms`, **and** the client's RTT map holds a participating node whose RTT beats the best holder's by at least `proxy_warming.margin_ms`. Otherwise the client routes directly to the best holder.
- **Candidate pool.** The participating nodes in the client's registry-backed discovery set ([ADR 001 § Node Discovery](001-network.md#node-discovery-registry)), less the distant holders.
- **Ranking key is measured RTT only.** The client does not read the self-attested `region` ([ADR 001 § Node Region Metadata](001-network.md#node-region-metadata)). RTT cannot be forged: a node that misreports its region shows a high RTT and is never a proxy.
- **One proxy, not a fan-out.** The client routes to the single best candidate. One regional copy is enough, and a fan-out multiplies the cold-pull cost.
- **Recovery.** The client runs one acquire loop over every candidate holder, the proxy included. A holder that refuses, stalls or fails does not stop the fetch. The loop cools, drops or waits on it as [ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail) specifies. All candidates draw on the one shared payment pool ([ADR 003 § Decision](003-payments.md#decision)), so a move to another candidate escrows no new deposit. The client resumes the partial it holds, so it pays nothing twice.

Proxy warming is on by default (`proxy_warming.enabled = true`) and can be turned off. A declining or stalled proxy cools, and the loop continues with another candidate, so the default cannot regress a fetch. The only client-visible cost is a bounded latency premium the first time a locale warms a blob.

### Client RTT map and latency discovery

Proxy ranking needs the client's RTT to participating nodes that do **not** hold the blob, which the normal discovery path never contacts. The node's candidate cache ([ADR 001 § Candidate cache](001-network.md#candidate-cache)) is a short, hash-keyed cache of positive results, not a latency record. So the client keeps its own latency structure.

- **Per-peer RTT map.** The client keeps a bounded map keyed by operator address, because several operators can claim one NodeId ([ADR 003 § OperatorRegistry and NodeId Claims](003-payments.md#operatorregistry-and-nodeid-claims)). It smooths samples with an EWMA and bounds the map with LRU. An entry older than the latency TTL is stale: the open-less fast path skips it, and the next discovery round samples it again. Only the QUIC path RTT of a discovery open's answer is a sample ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). The time to an answer or to the first byte is not a sample: on a cache miss it measures the cache state of the content, not the distance to the node.
- **Persisted, unified store.** The client persists the map under its data directory, one record per operator address, together with the operator's registry row. A record also carries the node's last quoted `rate_per_mb` as an unsigned diagnostic hint. Selection never ranks on it, and the client always pays against the signed `StreamResponse.rate_per_mb`. A client that restarts keeps its map.
- **Active latency discovery.** Passive samples cover only the nodes a client already fetches from. A client runs a bounded background sweep of discovery opens to un-sampled or stale discovery-set entries, within each node's request rate budget ([ADR 005 § Request rate limiting](005-protocol.md#request-rate-limiting)). A sweep open carries a reserved sentinel hash, and nodes do not count it toward any demand metric ([ADR 022 § Popularity Signals](022-content-discovery.md#popularity-signals-and-market-dynamics)).
- **Cold start.** Until the map covers a node that beats the best holder by the margin, the client routes directly. One warming-capable client per locale is enough to seed a blob: once the warmed copy publishes its DHT STORE, every later client finds the near holder through the normal path.

### Discovery-open roles: client-optional, node-to-node load-bearing

Discovery opens ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)) serve two purposes. In both, the voucher self-enforces the price ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)).

- **Node-to-node discovery opens are load-bearing.** A node that fills a request by pull-through needs an upstream that covers its range: an `ok: true` answer with its coverage, the path RTT, and `rate_per_mb`. This is the FIND_VALUE then discovery-open path of [ADR 022 § FIND_VALUE Flow](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup). It resolves full and partial holders alike. The node pays on the discovery stream of its first upstream, so the open is also the first paid leg.
- **Client discovery opens are optional.** A client can route straight to its RTT-nearest node and take the price from that stream's signed `StreamResponse.rate_per_mb`. It accepts with the first voucher or cancels ([ADR 005 § `cdn/client/v1`](005-protocol.md#cdnclientv1--paid-delivery-protocol)). A client can still send discovery opens when it wants fresh RTT, quotes and coverage.

### Node serving: window-paced pull-through

A node that receives a `cdn/client/v1` `StreamRequest` for a blob or range that it does not hold fills it by pull-through, paced by payment:

- The node pulls from an upstream that the normal `cdn/dht/v1` path finds. It verifies each chunk group against the root hash, writes it to its store, and forwards it to the client as it lands.
- The pull runs ahead of delivery only as far as the downstream stream has paid ([ADR 003 § Credit Window](003-payments.md#credit-window)), plus three chunk groups for the bao roundings and the leaf that the next frame needs. A request that pays nothing makes the node pull nothing. An abandoned request leaves at most those three chunk groups of unpaid upstream spend. The payer sets how far payment runs ahead, and its credit window grows with the bytes it verifies, so the pull does not wait one round trip per chunk.
- The store holds partial blobs. The node serves any verified range it holds and accumulates `H` across requests until it holds the whole blob.
- A request can cover chunk groups that the node holds and chunk groups that it lacks. The node reads the held groups and their proof nodes from its store as the stream reaches them. One read of proof nodes covers one chunk group. So the disk reads and the memory of a serve follow what the stream has paid for, not how much of the blob the node holds.

The first credit on a stream for content the node lacks is the trigger ([ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams)). There is no warming flag and no accept or decline handshake. The node runs this path only for a requester that is not a participating operator ([ADR 005 § Pull-through](005-protocol.md#pull-through)). A node that evicted `H` after it answered pulls the range again and serves. From the first credit to the end of the stream, the stream pin keeps capacity eviction away from the blob ([ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams)).

The node's own upstream pull is an ordinary cache-miss pull against actual holders, so a proxy never chains through another non-holding proxy. The node asks each upstream only for blocks that it advertises, verifies the size proof on its first open, and serves that proof on its own response. It never uses itself or the requester as its upstream. To stop partial holders from pulling one blob from each other in a loop, a node refuses `NotFound` a whole-blob request from a participating operator while its own upstream open for that blob is in progress.

### Warming is a relay-edge mechanism

A node relays a miss it cannot serve from its own backend only when its `cache.relay_foreign_namespaces` policy permits it ([ADR 002 § Retrieval by namespace](002-content-addressing.md#retrieval-by-namespace)). An origin-only node declines such a miss with `Declined` ([ADR 005 § Open-time refusal classes](005-protocol.md#open-time-refusal-classes)), and the client fails over at the cost of one round trip. So warming seeds regional copies only on cache-only nodes that relay. No wire field tells a client a node's role in advance, because such a field is self-attested and saves only that one round trip.

### Origin-tier pull-through: ranged fetch + external outboard

An origin backend (S3, R2, B2, HTTP or filesystem) is a byte store with no bao tree. So the origin publishes the proof material beside each blob, in the `.meta` object that [ADR 038 § Size proof](038-bao-verified-range-streaming.md#size-proof) defines: the blob size, its size proof, the source paths that hold the bytes, and the pre-order outboard. `decdn origin index` writes the `.meta` objects. The publisher's files stay at their own paths.

- **Ranged fetch.** The node reads the `.meta` header with one bounded read, verifies the size proof against `H`, and memoises the answer per origin root. To serve bytes `[a, b)`, it reads the outboard from the `.meta` and the data as a ranged read of a source path. It takes the first source whose first chunk group verifies against `H`.
- **Verification is self-validating against `H`.** The outboard is untrusted. A tampered outboard, a tampered data range or a wrong root fails verification, because every hash must chain up to `H` ([ADR 002 § Content Addressing](002-content-addressing.md#adr-002-content-addressing)). A source that changed after the index ran fails verification and is an origin fault. The node never checks the fingerprint.
- **Namespaces per origin root.** Each configured origin root lists the namespace ids it holds. A miss with a non-zero request namespace reads only the roots that list it. A miss with the zero namespace reads every root. A root is a place to look, not a content gate ([ADR 002 § Hash-to-namespace association](002-content-addressing.md#hash-to-namespace-association)).
- **Bounded reads.** The node reads data in bounded windows and caches outboards in bounded memory, so a fill holds a fixed amount of memory for any request size. Each origin read has a time budget that grows with the read size, and runs under the origin's circuit breaker and retry policy. A read past its budget is an origin fault. The presence reads of `.meta` objects run under a second circuit breaker, and those for unpaid requests have budgets ([ADR 005 § Request rate limiting](005-protocol.md#request-rate-limiting)).
- **A missing or broken object is an origin fault.** Before it signs `StreamResponse`, the node reads no outboard and no data. It reads only the memoised `.meta` header, and a prefix listing when the budget for unseen hashes is spent. A cut-short outboard, a root with no source left, a range the origin does not serve, or a window that fails verification ends the fill as an origin fault. The node memoises the fault for the fault TTL, and does not answer `ok: true` from that origin for the hash until it expires. A blob with no `.meta`, or with a header whose proof does not verify, has no proven size, so the node does not serve it from the origin.

### Origin-tier miss: stream-while-store

A cache miss against an origin streams origin bytes to the paying client while the node admits the same bytes into its store. This holds for a whole blob, a bounded range and a resumed tail. The pull leg draws only the missing chunk groups of the span. The serve leg signs `StreamResponse` before the first draw and streams each verified group as it lands, so time to first byte does not wait for the span. The node never holds a requested span in memory. Payment pacing, the credit bound and abandonment handling are the same as on the node-to-node path. A blob larger than `max_blob_size` also has a delivery window (see below). Tampered bytes fail verification mid-stream, and the node never commits unverified bytes as a local copy.

The node stores origin bytes only while it holds less than `max_blob_size` of the blob ([ADR 005 § Error Handling and Retry Semantics](005-protocol.md#error-handling-and-retry-semantics)). Past that point it serves by origin pass-through: it verifies each chunk group against `H` and gives it to the serve leg without storing it. A stream for a blob larger than `max_blob_size` owns its pull from the first byte, and no other stream attaches to it. Its pull stays within what the stream has paid for, and at most 8 MiB ahead of delivery. Three chunk groups come on top of either limit. The window moves in steps of 4 MiB, the size of one origin read, so it does not split the reads.

The redirect and host allow-list hardening on origin fetches applies to both the ranged data reads and the `.meta` reads.

The requesting stream's credit bounds the economic exposure of a speculative pull-through ([ADR 003 § Credit Window](003-payments.md#credit-window)). No node-wide or per-peer cap applies. The credit pacer is not a content-authorization mechanism. A node serves any hash it can produce to any paying requester. The serving rule keeps out content that no seated origin attests ([ADR 005 § Serving rule](005-protocol.md#serving-rule)), and held content leaves through the attestation lapse and the regional notice lists ([ADR 011 § Enforcement](011-content-takedown.md#enforcement)).

### Loop closure

Pull-through populates the node's cache, which fires the DHT STORE on commit ([ADR 022 § STORE Flow](022-content-discovery.md#store-flow-cache-event--dht-publish)). The node becomes a discoverable holder for `H`. The next regional requester measures its low RTT and selects it directly, so proxy warming stops for `H` in that locale.

A node publishes a STORE once it holds one verified 64 MiB block, with its coverage as ranges of blocks ([ADR 022 § Range-keyed partial-holder discovery](022-content-discovery.md#range-keyed-partial-holder-discovery)). So a warmed fragment is discoverable for the blocks it covers. The coverage on the record is a stale routing hint. The coverage of a discovery answer is the fresh authority.

### Parameters

| Parameter | Default | Purpose |
|-----------|---------|---------|
| `proxy_warming.enabled` | `true` | Master switch for the client-side proxy preference. |
| `proxy_warming.rtt_threshold_ms` | `150` | A best-holder RTT above this marks the holders as distant. |
| `proxy_warming.margin_ms` | `30` | A proxy must beat the best holder's RTT by at least this margin. |

No node parameter extends credit. The payer's credit-window settings set how far payment runs ahead ([ADR 003 § Credit Window](003-payments.md#credit-window)). The node pulls nothing past the stream's credit and the three-chunk-group allowance, and no operator setting widens that bound.

## Consequences

### Positive

- Closes the regional cold-start trap with no new wire surface and no demand-broadcast layer. The warming request is ordinary paid delivery.
- Proxy selection ranks by measured RTT, so a misdeclared region cannot attract warming traffic.
- Window-paced pull-through bounds speculative loss for every cache-miss serve, not only for warming.
- The DHT and selection loop is unchanged. This mechanism only seeds it, then disengages.
- The first client in a locale pays a bounded latency premium. Every later local client gets a warm nearby copy.

### Negative

- The first client to warm a locale for a blob pays one extra hop plus the cold upstream start-up. The lane watchdog and the acquire loop's recovery bound it.
- The RTT map and the background sweep are always-on client state and traffic, bounded by each node's request rate budget. A new client warms nothing until its map fills.
- A pool that cannot pay for one chunk gets no speculative pull-through. This is the intended trade against operator loss.

### Risks

- **Manufactured-demand routing.** A client can steer warming requests toward content it chooses. The node pulls only what the stream pays for, plus three chunk groups, and is paid for what it serves. The cost is self-limiting.
- **Parameter drift.** A payer's credit window set too low keeps its streams near stop-and-wait. Set too high, it puts more of the payer's own USDC at risk.
- **RTT-map coldness.** A client with sparse history can warm a closer but not the nearest proxy. Each discovery round adds samples, and any closer copy still improves locality.

## Cross-ADR Impact

- [ADR 001 § Node Selection Algorithm](001-network.md#node-selection-algorithm) and [ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model): clients add the proxy-warming pre-step and keep the per-peer RTT map. A client can skip per-request discovery opens and route by its RTT map. This ADR is the canonical specification of the RTT map.
- [ADR 005 § Wire Protocol](005-protocol.md#adr-005-wire-protocol): a node fills a request for an unheld blob or range by credit-paced pull-through, with no message-format change. It returns `NotFound` only when no provider is reachable or it declines.
- [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale): this mechanism is the locality complement to keyspace-routed discovery and reuses the STORE-on-commit loop.

## Acceptance Criteria

1. A client whose answering holders all exceed `proxy_warming.rtt_threshold_ms`, and whose RTT map holds a participating node that beats the best holder by `proxy_warming.margin_ms`, routes its `StreamRequest` to that non-holder. With no such candidate, it routes directly to the best holder.
2. Proxy ranking does not depend on peers' self-attested `region`. It depends only on measured RTT.
3. A node that fills a request for an unheld blob pulls only what the stream has paid for, plus three chunk groups. On client abandonment, its unpaid upstream spend is at most those three chunk groups, and the pull is not serialized to one round trip per chunk.
4. A request whose stream pays nothing makes the node pull nothing. The node continues to serve ranges it already holds.
5. After a warming serve completes the blob, the node publishes a DHT STORE for `H`, and a later regional FIND_VALUE returns the node as a holder.
6. A proxy that refuses or stalls does not fail the fetch: the acquire loop continues with the next usable candidate and the direct holder, with no error surfaced to the caller.
7. A node's upstream pull for a warming request targets actual holders through the normal `cdn/dht/v1` path, never another non-holding proxy.
8. The client keeps a per-operator RTT map apart from any hash-keyed cache. Only the path RTT of discovery opens feeds it.
9. Latency-sweep opens carry a reserved sentinel hash, and no node counts them toward demand.
10. An open-less client sends a `StreamRequest` with no discovery round, takes the rate from `StreamResponse`, and accepts with the first voucher or cancels. A node-to-node pull-through runs the full FIND_VALUE then discovery-open flow.
11. A cache-miss serve of any shape against an origin signs `StreamResponse` before the first origin draw, reads only the memoised `.meta` header, or a prefix listing when the budget for unseen hashes is spent, before that response, fetches only the missing chunk groups, verifies each against `H` with the untrusted outboard, and streams each verified group as it lands. A blob with no `.meta` that proves its size is not served from the origin.
12. A bounded or resumed cache-miss request whose offset is at or past the proven blob end is refused `Declined` before any success response, on every serve tier ([ADR 005 § Bounded byte ranges](005-protocol.md#bounded-byte-ranges)).
13. A miss with a non-zero request namespace reads only the origin roots that list it. A miss with the zero namespace reads every root.
