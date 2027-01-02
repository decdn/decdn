# ADR 005: Wire Protocol

**Date:** 2026-03-28
**Status:** Accepted

## Context

Nodes and clients communicate over QUIC connections established via iroh. This ADR defines what protocols run over those connections: how a client or node requests a blob and pays for it, and how a node discovers content across the network.

The protocol layer is distinct from the transport layer (iroh/QUIC) and the payment layer (vouchers, pools), so each can change on its own.

## Decision

Two core protocols negotiated via ALPN:

| Protocol | Participants | Purpose |
| --- | --- | --- |
| `cdn/client/v1` | requester ↔ node | Holder discovery and paid blob delivery (client→node, node→node on cache miss). A discovery open is a stream that carries no voucher yet |
| `cdn/dht/v1` | any node ↔ any node | Kademlia content discovery (FIND_VALUE / STORE / FIND_NODE). See [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale) |

There is no protocol-level role for settlement monitoring. Settlement and sweep events are public on the payment chain, and fee forwards are public on the governance chain, so anyone may analyze them off-chain.

Discovery and delivery use one protocol. A requester learns the quote, the proven size and the coverage of a node from the answer to a stream. The requester then pays on that stream, or cancels it ([§ Discovery opens](#discovery-opens)). A DHT lookup ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)) gives the candidates for those opens.

### `cdn/client/v1` — paid delivery protocol

Used for all delivery and all discovery: client→node and node→node (cache miss pull from an origin-backed or cached node). A delivering node MAY satisfy a request for a blob it does not hold by pulling through from the network, not only from its own configured origin, and serving the result, paced by the requesting stream's credit as [ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality) describes. This is the mechanism that warms a regional copy. The node runs this miss path only for a requester that is not a participating operator ([§ Pull-through](#pull-through)). A node that neither holds the blob nor can reach a provider for it answers `NotFound` ([Open-time refusal classes](#open-time-refusal-classes)).

```mermaid
sequenceDiagram
    participant P as Payer
    participant D as Delivering Node

    P->>D: StreamRequest {hash, namespace_id, payment_pool, pool_id, byte_offset, byte_len, timestamp_us} ++ Ext {binding?, capability?}
    D->>P: StreamResponse {hash, ok, rate_per_mb, timestamp_us, operator_sig} ++ Ext {outcome: Served(size_proof) | Refused(error), origin_attestation?, coverage, payment_pools?}

    alt ok = true and the payer picks this node
        P->>D: Voucher {sig, amt, chain_root, chunk_price, stream_bytes: 0} (opens the chain; the node runs funding admission on the first voucher)
        loop Every chunk_bytes (1 MiB)
            P->>D: ChunkPreimage {preimage, index} (ahead of the chunk, within the payer's credit window)
            D->>P: ChunkData {bytes} (sender-sized frames, sent against the stream's credit)
        end
        P->>D: Voucher {sig, amt, chain_root', chunk_price, stream_bytes} (closing amount-voucher: folds the chain, rolls to a fresh root, states the residual it pays)
        P->>D: StreamEnd
    else the payer picks another node
        P->>D: stream reset (cancel)
    end
```

#### Discovery opens

A requester finds the holders of a blob with the stream that it pays on. A discovery open is a `StreamRequest` that the requester sends before it picks a node. The requester sends no voucher on it until it picks that node.

The requester opens one stream on each candidate at the same time. Each request names the pool and the span that the requester plans to fetch first. It is the same request that a paid leg sends: a discovery open differs only in that no voucher follows it yet. It carries the client binding, as on any stream ([§ Client identity binding](#client-identity-binding)). There is no unauthenticated open. The node gives a discovery open the same `StreamResponse` that it gives a paid request:

- `ok: true` with the size proof in the `outcome` (`Served(size_proof)`) and the node's live origin attestation in `origin_attestation` ([§ Serving rule](#serving-rule)). The node holds the span, it serves the span from its own origin with a proven size ([§ Bounded byte ranges](#bounded-byte-ranges)), or it found an upstream that proves the size and fills after the first credit ([§ Pull-through](#pull-through)).
- `ok: false` with a refusal class ([Open-time refusal classes](#open-time-refusal-classes)).
- `rate_per_mb`, the quote of the node, on every answer.
- `coverage`, the unsigned hint of the 64 MiB discovery blocks that the node holds or can serve, on every answer ([§ Coverage consistency](#coverage-consistency)).
- `payment_pools`, the unsigned hint of the `PaymentPool` contracts that the node accepts, on every answer ([§ Payment pool routing](#payment-pool-routing)).

The requester verifies each answer before it uses the answer ([§ Signer binding](#signer-binding)). The requester decides each answer when it arrives. It does no upfront ranking. An answer is a lane when all of these conditions are true:

- The answer is verified and its coverage is consistent with it.
- Its quote is at or below the rate limit of the lane ([§ Rate self-enforcement](#rate-self-enforcement)).
- Its operator is not an operator that the fetch already uses.
- It covers blocks that the fetch needs.
- A lane is free.

The first answer that serves the span becomes the first lane. The requester pays on its stream at once: the discovery stream becomes the first paid leg, narrowed to the leg when the leg is shorter, so the requester opens no second stream to that node. The round ends at that answer. The opens that are still pending continue, and each later answer joins the fetch when it arrives. An answer that does not serve the span does not end the round. When no asked node serves the span, the round waits for every open to end, and the fetch starts on the partial holders and on the nodes that refused with `NotFound`. A later answer asks for the first leg, and the first lane fetches that leg. So the requester cancels the later stream with a stream reset, and the lane of that holder opens the range that the fetch gives it. The requester cancels every answer that is not a lane at once. A cancel costs the node no more than the answer and its upstream lookup, because the node did no fill work and ran no funding admission ([§ Admission](#admission)).

Ranking decides only which holder gets a free lane when more holders wait than lanes are free. A client gives the lane to the waiting holder with the lowest path RTT. A node gives it by the unified selection score ([ADR 001 § Node Selection Algorithm](001-network.md#node-selection-algorithm)). Client ranking policy is [ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection).

A refusal with a non-empty coverage names a partial holder. The node holds those blocks, but not all of the span. The requester can open ranges inside those blocks.

The answer states only "I serve these bytes at this rate". It does not tell origin from cache. Origin status is a publisher-level commitment that `OriginAssignment` records ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)). Cache-only serving is permissionless and looks the same as origin serving on the wire. This is correct, because clients verify the bytes via BLAKE3 whoever serves them. What a discovery open reveals to third parties is in [ADR 017](017-privacy.md#adr-017-privacy-analysis).

A client whose persisted peer store holds enough fresh peers does not send discovery opens. It ranks those peers by their stored RTT, and each lane opens its own stream ([ADR 037 § Client selection policy](037-regional-proxy-warming.md#client-selection-policy-latency-driven-proxy-preference)). When no participating node serves the blob, a client sends the same discovery opens to the origins of the request's namespace ([ADR 012 § Origin fallback](012-client.md#origin-fallback)).

**Path RTT.** The RTT of a node is the QUIC path RTT of its connection. It is never the time from the request to the answer. A node can do work before it answers, for example an origin read, and that work says nothing about the distance to the node. A first exchange on a new connection uses the relay until hole punching selects a direct path. The requester does not wait for a direct path. It reads the RTT of the selected path when the answer arrives, and it marks the RTT direct or not direct. A client records the path RTT of each answer in its peer store after the lanes of the fetch have run. By then, the paid traffic has had time to select the direct path.

**Bounds.** A client bounds each discovery open at 5 s. It holds at most 8 discovery opens on one node at a time. A node bounds each discovery open of its miss path at 2 s: 1 s for the dial and 1 s for the exchange ([ADR 001 § Open response collection](001-network.md#open-response-collection)).

#### Coverage consistency

`coverage` is a sorted list of ranges of 64 MiB discovery blocks. Block `i` in a range means that the sender serves bytes `[i·64 MiB, min((i+1)·64 MiB, size))`. It states what the sender will serve:

- A cache holder names its whole cached blocks. When it serves a requested span that it holds only in part, it also names the blocks that the span touches. When it holds more ranges than the list can carry, it first names the ranges that meet the requested span, and then the others. It names the largest ranges first in each group. This rule applies when it serves the span and when it refuses it.
- A node that serves the span from its origin backend with a proven size names every block, as one range. It knows the block count from the proven size, and it serves any block by reading it from its backend.
- A node that is not an origin for the blob never names a block it does not serve.

No signature covers `coverage`. It is a hint, and it decides no payment. No decision that needs an attributable author reads it, and every serve stays attributable through the signed `ok` over `H`. The requester checks the coverage against the signed body and the requested span. It drops an answer where they disagree, as it drops an answer with a bad signature, and it does not score the peer for it:

- An `ok: true` answer covers every block that the span touches below the proven size.
- An `ok: false` answer has an empty coverage, or a coverage that does not cover the span.
- The answer for the empty blob has an empty coverage. The empty blob spans zero blocks, so the requester reads `ok` alone. It keys this case on the hash it asked for, which the signature covers, not on a size.

A coverage holds at most 16 ranges (193 bytes), and a whole blob is one range at any size. A list that is longer, out of order, or that has an empty, overlapping or adjacent range is malformed. A block at or past the block count of the proven size does not exist, and the requester ignores it. The DHT record carries the same list as a stale hint ([ADR 022 § Range-keyed partial-holder discovery](022-content-discovery.md#range-keyed-partial-holder-discovery)).

#### Pull-through

A node runs its network miss path only for a requester that is not a participating operator ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). The requester is a participating operator when two things are true. The address that its client identity binding proves ([§ Client identity binding](#client-identity-binding)) participates, and that address claims the connection's NodeId in the registry. A NodeId claim alone does not make the requester a node, because any operator can claim any NodeId ([ADR 016 § NodeId claims](016-contract-interactions.md#nodeid-claims)). A node signs the binding on each upstream open. A node that pulls for another node would let proxies chain, and partial holders that pull for each other would loop. Serving from the node's own origin backend is not a miss path, so an origin answers a node as it answers a client. There is no request flag.

Before the first voucher, a node does this for an open, and nothing more:

- one store lookup;
- for a blob that the node serves from its own origin, one walk over the origin roots that the request namespace routes to. The walk stops at the first root that proves the size. Each root costs one bounded read of the header of the blob's `.meta` object ([ADR 038 § Size proof](038-bao-verified-range-streaming.md#size-proof)), and the node memoises each answer per hash and root. Each remote root has budgets for these reads. When the budget for unseen hashes is spent, the node can first list one `.decdn/{hh}/` prefix of the root, in at most 8 list requests ([§ Request rate limiting](#request-rate-limiting));
- for a miss from a requester that is not a participating operator, a DHT lookup and unpaid opens to upstream nodes. The node answers with the size proof that it verified from its upstream, and fills only after the first credit ([ADR 037 § Node serving](037-regional-proxy-warming.md#node-serving-window-paced-pull-through)). The node can keep its upstream discovery stream open and use it as its paid upstream lane;
- one signature.

A node checks no pool and reads no chain before the first voucher. It holds no pin and starts no fill before the first credit ([§ Unpaid streams](#unpaid-streams)). A miss from a participating operator, or a miss that finds no upstream, answers a signed `ok: false` (`NotFound`).

Repeats of a hash reach the origin at most once per memo TTL, and an unpaid open never costs origin egress in proportion to the blob. The node reads the outboard and the range windows only after the first credit ([ADR 037 § Origin-tier pull-through](037-regional-proxy-warming.md#origin-tier-pull-through-ranged-fetch--external-outboard)). A cut-short outboard, a root with no source left, or a stale source is an origin fault. The node finds it after the first credit and refuses the stream with a `StreamError` before any `ChunkData`. The node memoises the fault for a fault TTL. Until it expires, the node does not serve the hash from its origin, and a miss runs the miss path from peers.

#### Admission

A node runs funding admission at the first voucher of every stream, before it sends a byte. Admission checks the pool status, the signer authorization, the capability, the lane and the deposit gate. A failure is a `StreamError` with the refusal class before any `ChunkData` ([Error Handling](#error-handling-and-retry-semantics)). The payer treats it as the same refusal that a signed `ok: false` states. A fill that admission allows and that then cannot run (the upstream is gone, or it does not cover the range) refuses the same way. The node checks the coverage of the upstreams it already opened before it takes the payer's proof. If the refusal comes after the first credit, before the stream's own pull pays any upstream, the node first returns the credit of the stream to the lane. A stream that attached to the fill of another stream keeps no such refund ([ADR 003 § Credit Window](003-payments.md#credit-window)).

So a discovery open costs the node no chain read. Load shedding also waits for the first voucher. The node decides it before it reads any pool state, so a stream that it sheds costs no chain read.

Admission holds almost nothing. The first voucher can be junk, and the pool check can wait for a chain read. So at admission the node takes no pin, starts no fill, and counts the stream only against the per-client serve cap of its client. The stream counts against the node-wide load-shed limit from its first credit. A client cannot pass its own cap by opening streams before it pays for them, and an unpaid stream sheds no other client. Load does not refuse a stream at its first credit, because the node has the payment. After that, load ends the stream only if it stalls ([§ Stalled streams](#stalled-streams)). A free stream ([§ Quote rules](#quote-rules)) has no first credit, so it takes the pin and the slot at admission.

#### Unpaid streams

A stream is unpaid from its answer until its **first credit**: the first proof that adds to the stream's credit ([ADR 003 § Credit Window](003-payments.md#credit-window)). A voucher that only opens a chain credits nothing. The first voucher starts admission ([§ Admission](#admission)). The first credit takes the pin and the node-wide load-shed slot and starts any fill. The pin protects the blob against capacity eviction ([ADR 040](040-cache-policy.md#pinning-durable-operator-evict-and-the-open-stream-pin-stay-engine-enforced)). The pin ends when the stream ends: on payment to the end, a cancel, a reset or a timeout. A takedown or an operator evict still removes a pinned blob.

An unpaid stream holds no pin, no node-wide load-shed slot and no fill. It counts only against the per-client serve cap of its client. Capacity eviction can remove its blob before the first credit. Then a node that cannot fill the blob again ends the stream before any `ChunkData`, and the requester opens the span on another holder.

An unpaid stream dies within seconds. These time bounds apply:

- **First voucher.** A node waits for the first voucher of an unpaid stream for 2 s from the answer. Traffic on other streams of the connection does not extend this wait. A requester that takes the answer pays about one round trip after it. After the deadline, the stream ends. Each later wait for a proof is separate. It ends after 10 s with no transport progress, and after 30 s in all cases.
- **Connection.** A connection on which no voucher or preimage reveal has credited the lane closes 3 s after its last stream ends ([§ Connection lifetime](#connection-lifetime)). A proof that the node rejects does not count. A proof that credits no bytes does not count. A connection with a crediting proof keeps the idle close of 30 s.
- **Request.** A node waits 2 s for the request frame of a stream.
- **Work slot.** When the work pool is full, a new connection can take the work slot of an unpaid connection that has held it for 3 s ([§ Connection lifetime](#connection-lifetime)).

The node has no count of unpaid streams. The per-connection stream cap ([§ Concurrent stream limits](#concurrent-stream-limits)) and the request rate limit ([§ Request rate limiting](#request-rate-limiting)) bound the unpaid streams of one peer.

#### Stalled streams

A paid stream holds a load-shed slot and a blob pin, and its connection holds a work slot. A client can pay for one chunk and then stop. It sends no more proofs, or it does not read. The time that a stream waits for its client therefore has a limit on a loaded node, and on a node with a low disk.

- **Clock.** The node counts the time that a paid stream waits for its client: for a proof, or for room to write. It does not count the time that the stream waits for the node: a store read or a fill. A slow path also uses this time. The stream pays for these waits in bytes, at 3 s for each 1 MB. A stream is stalled while it waits past the time that it paid for.
- **Bytes, not proofs.** A proof can credit one byte, and a client can open many streams. So no proof buys a fixed time, and a new stream has no free time. The bytes of the first credit pay for the first waits. After that, only the paid bytes that the node sends pay. Unused time does not add up: a stream never has more than 3 s. If the node returns the credit of a stream that it refuses, the stream loses the time too.
- **Load-shed slot.** The node becomes pressured when its node-wide streams reach the high-water mark. It stays pressured until they fall to the low-water mark. When a stream takes its node-wide slot on a pressured node, the node ends the stream that has been stalled the longest. A paid stream takes that slot at its first credit, so a proof that pays nothing ends no other stream. A free stream takes it at admission.
- **Low disk.** While the node's free disk is low, it ends the stream that has been stalled the longest, once each second, whether or not the node is pressured. A stream pins its blob, and eviction needs the space ([ADR 040 § Low disk](040-cache-policy.md#low-disk)).
- **Work slot.** A connection on which every paid stream is stalled has no shield. When the work pool is full, a new connection can take its work slot ([§ Connection lifetime](#connection-lifetime)).
- **End.** A stream that waits for a proof ends with a `StreamError` `NotFound`. A stream that waits in a write resets with `RATE_LIMITED`, because a frame can be partly on the wire. The requester keeps its verified bytes and asks another node for the rest. The node keeps the credit that it did not send.

A node that is not pressured, has a free work slot, and has enough free disk ends no stalled stream. A free stream never stalls. The first 1 MB of a stream pays for at most 6 s of waits: 3 s when the client pays for it, and 3 s when the node sends it. Each later 1 MB pays for at most 3 s. The wait for a fill has its own limits: the node stops a pull on which no verified byte arrives. A client that also controls the upstream of a blob can hold a slot until then, for the price of the first credit.

**Shed tiers.** When only the node-wide limit is reached, the node sheds a miss and serves a hit. It also serves a miss while it has a stalled stream, because the new stream takes the place of the stalled one. The per-client serve cap and a spent egress budget shed both tiers. A low free disk sheds every miss, and no hit ([ADR 040 § Low disk](040-cache-policy.md#low-disk)). In the other cases, a node that holds an origin seat in the namespace of the request serves its own backend in the hit tier. Other nodes cannot always serve that content. A request that names no namespace, or a namespace in which the node holds no seat, stays in the miss tier.

#### Rate bounds

A node advertises its configured `rate_per_mb` verbatim in every `StreamResponse` to a peer outside its `payment.free_peers` list ([§ Quote rules](#quote-rules)). A node reads no contract state for its quote. `MAX_RATE_PER_MB` = 1000 base units per MB (~$1/GB, ~100× the expected market rate) bounds `rate_per_mb` from above at the wire layer. It is the largest `rate_per_mb` the wire decodes. Vote weight does not depend on the rate or on the bytes served ([ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)).

#### Quote rules

A node quotes one rate to each request. The rate is the configured `rate_per_mb`, which is always above zero. The exception is a peer in the node's `payment.free_peers` list. That list holds the NodeIds of the operator's own nodes and gateways. A listed peer gets a quote of zero.

- The QUIC handshake proves the requester's NodeId. An unlisted peer cannot get the zero quote.
- The node decides the quote before any pool gate. A discovery open of a listed peer also quotes zero, so selection sees the free peer.
- A free stream needs no client binding, no lane and no pool. The node answers it, takes the blob pin and the load-shed slot, and sends without a first proof. The takedown and attestation checks still run before each frame.
- At a zero quote the payer sends no proof and no voucher, and it keeps no credit window. The window converts the pay-ahead cap to bytes at the quoted rate, so a zero rate has no payer exposure.
- A requester accepts a zero quote from any node. Paying nothing never harms a payer.
- Every zero quote has a selection score of zero. A node orders zero quotes by RTT.
- The operator changes the list with a config reload. A stream keeps the quote it got when its request arrived.

#### Rate self-enforcement

The requester protects itself against the price:

- The quote is in the signed answer, so the requester sees the price before it pays anything.
- A requester refuses a quote above its own price limit (`max_rate_per_mb`). A client always has a limit: 20 micro-USDC per MB by default. Its user can set 1 to `MAX_RATE_PER_MB` (1000), which accepts any price. A limit of 0 is an error. The limit of a node that pulls from another node is a separate setting ([ADR 041 § The buy ceiling](041-refuse-to-serve.md#the-buy-ceiling)). A client never pays a node that quotes above the limit: discovery gives it no lane, and a lane refuses such a stream. An `Unfunded` answer above the limit is a price refusal, so it causes no top-up. This is local policy. No governance ceiling is necessary.
- Each lane has a rate ceiling for the fetch. The ceiling is the first verified quote of the lane's node in the fetch. This is the node's discovery answer. If no discovery answer quoted the node, it is the first stream that a lane opens on the node. The ceiling is the lower of this quote and `max_rate_per_mb`. A later stream on the lane (a stripe leg, a gap fill, a retry or a resume) that quotes above the ceiling is refused unpaid. The node then leaves the fetch, and the other sources take its ranges. So a node cannot win ranking at one quote and then charge a higher rate for the rest of the fetch.
- The requester signs the price into each voucher as `chunk_price`. The node refuses a voucher whose `chunk_price` is not its quote (`ChunkPriceMismatch`), and a voucher that pays below its quote for the bytes that the voucher assigns to its stream (`Underpaid`). See [`VoucherRejected` semantics](#voucherrejected-semantics).
- The requester prices each byte at the rate of the stream that carries it, and its ledger never moves down. So a later rate never prices an earlier byte, and a node that states an old watermark does not make the requester pay again.

So a requester pays only a rate that it saw in a signed answer and accepted.

#### Client identity binding

`StreamRequest` holds the base fields `hash`, `namespace_id`, `payment_pool`, `pool_id`, `byte_offset`, `byte_len` and `timestamp_us`, and an extension with two optional fields:

- `binding`: the client's Ethereum address and its EIP-712 `BindNodeId` signature, for a client with an ephemeral off-chain NodeId-to-address binding ([ADR 003 § Off-Chain Ephemeral Binding](003-payments.md#off-chain-ephemeral-binding-for-clients)).
- `capability`: the pool owner's spending capability for the stream's signer ([ADR 003 § Capability delegation](003-payments.md#capability-delegation)).

The client sends the binding in the first `StreamRequest` on a connection. The node verifies the EIP-712 signature via `ecrecover` and caches the verified binding for the connection's lifetime. Later requests on the same connection may omit it. The client does not omit the capability. It attaches the capability to every request. A node opens a lane only from a capability that the client presents to that node. The node drops a lane that has paid nothing ([ADR 003 § Off-chain voucher state persistence](003-payments.md#off-chain-voucher-state-persistence)). The node admits a paid stream without a capability only while it holds a lane for the signer and the pool holds a registration for that signer. Voucher attribution does not come from the binding: the address a voucher must recover to is the capability-authorized `signer` for the pool ([ADR 003 § PaymentPool](003-payments.md#paymentpool)). The binding is a gate against it: the node refuses a request whose voucher `signer` is not the bound address before it delivers any bytes, since its vouchers would fail verification anyway. A binding that fails to verify gets `MALFORMED_MESSAGE` ([§ Application error codes](#application-error-codes)).

**Voucher wire format:** `Voucher {sig, amt, chain_root, chunk_price, stream_bytes}` above is shorthand. The EIP-712 signed data covers the structure from [ADR 003](003-payments.md#adr-003-payment-model): `{poolId, provider, amount, chainRoot, chunkPrice}`. The fields `signature`, `amount`, `chain_root`, and `chunk_price` are transmitted on the wire. The voucher also carries one unsigned field. `stream_bytes` (`u64`, a postcard varint, the last field) states the bytes of the lane's payment that the voucher pays to the stream that carries it: the residual on a closing voucher, and `0` on a voucher that pays no new bytes ([ADR 003 § Credit Window](003-payments.md#credit-window)). No signature covers it, because the node credits it only out of the lane's money that no stream has claimed. The rest are derived from stream context: `pool_id` is in `StreamRequest`, and `provider` is the delivering node. The signature must recover to the `signer`, the requester's verified Ethereum address from the binding (a node on its miss-pull leg sends one too). Vouchers carry no nonce. The monotone cumulative `amount` handles ordering and replay, and the chain index orders preimages ([ADR 003 § Voucher ordering](003-payments.md#voucher-ordering)). The receiver reconstructs the full typed data to verify the signature.

#### Signer binding

The delivering node advertises its `rate_per_mb` in `StreamResponse`. The payer accepts by sending the first voucher, or it cancels the stream and tries another node. There is no surprise pricing. `timestamp_us` in `StreamResponse` is the requester-generated microsecond timestamp from `StreamRequest`, echoed back unchanged.

`operator_sig` is an EIP-712 secp256k1 signature over `{hash, ok, rate_per_mb, timestamp_us}`. The operator signs it with its Ethereum key. `operator_sig` is mandatory and non-empty on every `StreamResponse`, including the answer to a discovery open. The signature covers the full signed body, so a party cannot alter a signed field and reuse a valid signature. `ok` is a message-integrity field: a node cannot change the delivery status of a signed answer.

```solidity
bytes32 constant STREAM_RESPONSE_TYPEHASH = keccak256(
    "StreamResponse(bytes32 hash,bool ok,uint64 ratePerMb,uint64 timestampUs)"
);

EIP712Domain({
    name: "OperatorRegistry",
    version: "1",
    chainId: <deployment chain>,
    verifyingContract: <OperatorRegistry address>
})
```

The signature uses the `OperatorRegistry` EIP-712 domain. The client binding uses the same domain ([ADR 003 § Binding Message Format](003-payments.md#binding-message-format)). The origin attestation that a DHT record carries uses it too ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). Each message has its own type name, so a signature over one type never verifies as a signature over another type. The domain binds each signature to one chain and one deployment. A verifier identifies the deployment by the `OperatorRegistry` address. No contract reads a `StreamResponse` signature: it is off-chain evidence.

`hash` echoes the hash of the `StreamRequest`. Implementers include it when they build and verify the typed data. The signed `StreamResponse` names no pool and no payer. It is a statement by the node about its own serve of a hash, so a third party can verify it without the request. A pull receipt carries it as portable evidence ([Appendix: Pull Receipts](appendix-pull-receipts.md#appendix-pull-receipts)). No signed field holds the blob size. A response states the size only in its size proof, which the receiver verifies against `hash` ([§ Bounded byte ranges](#bounded-byte-ranges)).

**The node signs only a timestamp near its own clock.** A requester MUST stamp `timestamp_us` from its current wall clock. The node refuses a `StreamRequest` whose `timestamp_us` differs from its own clock by more than 30 seconds. The refusal is a stream reset with the `TIMESTAMP_SKEW` error code ([§ Application error codes](#application-error-codes)) and no signed response. So every timestamp the node signs lies within 30 seconds of its clock at admission. The bound matters because other parties read the signed timestamp: a pull receipt carries it as the approximate time of each serve. Without the bound, a node would sign a serve time that the requester chose. The node checks the timestamp once, at admission. Later responses on the stream sign the same timestamp as it ages, so a transfer can run longer than 30 seconds.

The iroh QUIC handshake authenticates the peer's NodeId key. `operator_sig` attributes the message body: a requester recovers the Ethereum address with `ecrecover`, and that address is the operator of the answer. The requester pays that address. It reads no chain state to attribute the answer, and it does not look up a payee by NodeId ([ADR 003 § OperatorRegistry and NodeId Claims](003-payments.md#operatorregistry-and-nodeid-claims)). A node can sign with any key. The signature still commits the signer to the signed quote, and the voucher pays the signer. Recovery is by ECDSA only, never ERC-1271 ([ADR 024 § The signature partition](024-account-abstraction.md#the-signature-partition)). There is no opt-out. Requesters MUST reject responses with missing or zero-length `operator_sig`, and MUST recover the signature before they act on the response. A length check alone leaves the quote unattributed: selection reads `ok` and `rate_per_mb` off the response, and neither binds the peer to anything until the signature recovers. A response that fails to recover is dropped as requester-local policy. It MUST NOT be scored against the peer, because a signature that does not recover attributes nothing to anyone.

#### Serving rule

A node serves a hash only while it holds a live, valid origin attestation for it, in any namespace. The empty blob needs none. Every `ok: true` answer for a non-empty blob carries that attestation in the unsigned `origin_attestation` field. [ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation) defines the attestation, how a node gets one and when the node checks it.

#### Namespace routing

`StreamRequest` carries `namespace_id`, the namespace the content is published under (see [ADR 002 § Retrieval by namespace](002-content-addressing.md#retrieval-by-namespace)). The delivering node routes on it:

- **`namespace_id != 0`**: the node resolves the namespace's authorized origins via `OriginAssignment.getOrigins(namespace_id)` ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)) and, on a cache miss, pulls from one of them. If none hold the bytes, the fetch fails.
- **`namespace_id == 0`**: the request does not name the namespace. A discoverable hash needs none: its DHT records carry the attestation of a seated origin. Namespace 0 holds no seats, but a node that holds a live attestation for the hash in any namespace serves the request. The node serves from its local cache, from DHT-discovered holders, or from the origins that those holders' attestations name ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). A cache miss with no valid DHT record fails with `NotFound`.

`namespace_id` is a routing hint, not a trust anchor ([ADR 002 § Hash-to-namespace association](002-content-addressing.md#hash-to-namespace-association)).

#### Payment pool routing

A pool id is unique only inside one `PaymentPool` contract. Many payment chains run at once, and one chain can run many `PaymentPool` contracts: a publisher or an operator can deploy its own. `StreamRequest` therefore carries `payment_pool`, the CAIP-10 account id of the contract that holds `pool_id`. Each node accepts a configured list of contracts on each of its payment chains. The node routes on `payment_pool`:

- **A contract the node accepts.** The node reads the pool, checks the voucher domain and redeems against that contract. The voucher domain binds the chain id and the contract address of `payment_pool` ([ADR 003 § PaymentPool](003-payments.md#paymentpool)).
- **A contract the node does not accept.** The node answers the blob status as for any other contract, and the answer lists the contracts it accepts in `payment_pools`. The pool does not change whether the node holds the blob or what it quotes. The node refuses the contract `Declined` at admission, the first voucher, before it reads any pool state. The requester removes the node as for any `Declined`.

**Accepted payment pools.** The unsigned field `payment_pools` of every `StreamResponse` lists the CAIP-10 account ids of the `PaymentPool` contracts against which the node redeems vouchers ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)). The node sets it on a served answer and on every refusal, so a discovery open tells the requester where the node is paid. The list holds at most 8 entries, and a receiver ignores any entry past the eighth. The field is a hint, and `operator_sig` does not cover it. A wrong hint costs the requester one refusal at admission, because the node checks `payment_pool` there on every stream. A requester picks a contract that is in both this list and its own configured contracts. It prefers a contract where it already holds a pool over one where it must open a pool. A node that omits the field accepts only the first contract in the requester's configuration.

A discovery open names a pool on the requester's most preferred contract: a contract where it holds a pool, else its first configured contract. The requester routes each node that answers by its list. It uses the winner's stream as its first lane only when that stream named the contract the winner is routed to. Otherwise the lane opens its own stream.

A requester pays through one contract at a time, because its deposit gate covers one pool. A fetch therefore runs one pass for each contract that at least one node is routed to, in the requester's order of preference. An origin that the client asks as a last resort can take the current pass, or run an earlier pass once more ([ADR 012 § Origin fallback](012-client.md#origin-fallback)). A client does not run a pass for a standby alone ([ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail)). Each pass fetches only from the nodes routed to its contract. A file download resumes its partial file in the next pass. A bundle pull runs the same passes over its files. A pass skips each file that an earlier pass completed, and resumes each partial file. A stream that wrote bytes does not run another pass, because the bytes it wrote cannot be taken back.

A node that pulls a cache miss from an upstream node is a requester too. It pays through one of its own accepted contracts: the first one by the same order of preference. Its discovery opens name a pool on that contract. It pulls only from an upstream whose `payment_pools` hint routes it to that contract.

**Pool identifier.** `PoolAccount` is a CAIP-10 account id: a CAIP-2 chain id, a colon and an account address, such as `eip155:42161:0xab16a96d359ec26a11e2c2b3d8f8b8942d5bfcdb`. The chain id is a namespace, a colon and a reference. It holds at most 41 bytes, and the namespace and the reference use the CAIP-2 character sets. The address holds 1 to 128 characters of the CAIP-10 character set. So a `PoolAccount` holds at most 170 bytes. A receiver rejects an identifier that breaks these rules. An EVM chain uses the `eip155` namespace and its EIP-155 chain id. An EVM contract address is `0x` and 40 hex digits. The receiver compares it without regard to case. Any other kind of chain uses its own namespace, so a non-EVM payment chain needs no change to this message.

#### Seek and resume

`byte_offset` supports seek and resume: on failover, the requester reconnects to a different node and resumes from the last BLAKE3-verified byte.

#### Bounded byte ranges

`byte_offset` is the start of a request; `byte_len` bounds its **end**. A request expresses the half-open range `[byte_offset, byte_offset + byte_len)`, with `byte_len == 0` meaning "to end-of-blob". A bounded range lets a node scope a cache-miss **origin** fetch to exactly the requested bytes ([ADR 037 § Origin-tier pull-through](037-regional-proxy-warming.md#origin-tier-pull-through-ranged-fetch--external-outboard)). It also scopes payment. `total_bytes`, the size that the served response's size proof states, stays the **full blob size**: the buyer derives remaining bytes as `total_bytes - byte_offset`, and the serving node needs the blob size to frame bao verification of the range. The **delivered, metered** byte count for a bounded request is `min(byte_len, total_bytes - byte_offset)`, or the whole tail when `byte_len == 0`. A node that ignored `byte_len` would over-deliver and over-bill, so every node reads it.

A node refuses a `byte_offset` at or past the proven size with `Declined`. When a range's end overflows or runs past the blob end, the node serves the range up to the blob end.

**A node proves the blob size.** A size proof is the only way a message states a blob size ([ADR 038 § Size proof](038-bao-verified-range-streaming.md#size-proof)). A `StreamResponse` with `ok = true` has a served outcome, and that outcome is its size proof: a served response without a proof cannot exist. The receiver MUST verify the proof against the content hash before it uses the size: before it plans or splits ranges, allocates, compares the size with a cap, or pays against it. A receiver that gets a proof that does not verify treats the response as a fault of that node. A node states no size that it cannot prove:

- A node that cannot prove the size does not answer `ok: true`. Its refusal names no block.
- A partial holder that has no proof and does not hold the last chunk group serves the request as a cache miss. Its upstream pull brings the proof.
- A node that pulls a blob keeps the proof that it verified from its upstream, and serves that proof before it holds the tail of the blob. When it evicts the blob, it drops the proof.

#### Payment quantum and credit window

The `cdn/client/v1` byte-accounting granularity is fixed at 1 MiB (`CHUNK_BYTES`). Both the payer and the delivering node derive chunk boundaries from this constant, so it carries no wire field and there is nothing to negotiate ([ADR 003 § Chunk Cadence](003-payments.md#chunk-cadence)).

The protocol is self-enforcing: payer stops sending proofs → delivering node stops sending chunks; delivering node stops sending chunks → payer stops sending proofs.

A proof is one of two messages. A `Voucher` is signed and carries the lane's cumulative `amount` plus the `chain_root` that heads the current hash chain. A `ChunkPreimage` is unsigned and advances that anchor by one chunk without a signature ([ADR 003 § Hash-chain metering (PayWord)](003-payments.md#hash-chain-metering-payword)).

**`ChunkPreimage` wire encoding.** The body is `preimage ‖ index`: 33 bytes flat, a 32-byte preimage and a one-byte index, with no length prefix and no varint. The byte is the chain index as-is. Releasable indices are `1..=255`. Index 0 names `chain_root` and settles the voucher's own `amount` at redemption, so it never travels the wire, and a receiver rejects it (`ChainIndexZero`). The same byte is the low byte of the packed `claim` word that the node submits on-chain ([ADR 003 § Voucher signatures are compact](003-payments.md#voucher-signatures-are-compact-and-their-signers-are-eoas)), so a chain adds at most 255 chunks (255 MiB) over its anchor.

The node verifies a preimage by hashing it forward to the deepest preimage it already holds on that stream, and advances the lane-wide chain index whichever stream carried the message. The preimage pays one chunk to the stream that carried it.

Delivery and payment are not lock-stepped at the chunk. A payer pays ahead within a **credit window** of several chunks ([ADR 003 § Credit Window](003-payments.md#credit-window)), and a node sends a frame only when the stream's confirmed payment covers it. There is no per-proof acknowledgement on the wire. The node's delivery is the implicit acknowledgement: a proof that the node does not accept stops delivery, and the payer sends it again. The window is payer policy and appears in no wire field. It bounds the payer's exposure to one window of payment ahead of delivery on each stream, and the node's exposure to unpaid delivery is zero. At a window of one chunk this is strict stop-and-wait, so the two ends interoperate at any window that the payer chooses.

`ChunkData` payloads carry the bao interleaved verified-stream encoding, and the receiver verifies each chunk group against the BLAKE3 root as it arrives, at any `byte_offset` ([ADR 038](038-bao-verified-range-streaming.md#adr-038-bao-verified-range-streaming-on-cdnclientv1)).

### Connection Management

One QUIC connection per `(local_node, remote_node, ALPN)` tuple. Multiple requests to the same node on the same protocol reuse the existing connection via QUIC's native stream multiplexing: each `StreamRequest` opens a new bidirectional QUIC stream. A client fetching 100 blobs from one node opens 1 connection with 100 concurrent streams, not 100 connections.

Different ALPNs require separate connections (TLS ALPN is negotiated at connection establishment); a `cdn/dht/v1` connection and a `cdn/client/v1` connection to the same node are always distinct. Discovery opens and paid streams to one node share its `cdn/client/v1` connection.

Every deCDN implementation completes its full TLS 1.3 handshake before application bytes flow, on every ALPN: no request is ever sent as replayable early data. This binds implementations, not the wire. iroh accepts early data on any ALPN regardless of what the handler does, so the emitter holds the property: no code asks for early data. TLS session resumption still applies: a client reconnecting to a node it has already spoken to skips certificate transmission and signature verification, though the ECDHE key exchange still runs. Stream multiplexing on connections that stay open dominates the steady-state cost.

#### Concurrent stream limits

Maximum concurrent bidirectional streams per connection, set via QUIC transport parameter `initial_max_streams_bidi`:

| ALPN | Max streams | Rationale |
| --- | --- | --- |
| `cdn/client/v1` | 100 | Enough parallelism for bulk fetching (e.g., video manifest + segments) without exhausting server resources |
| `cdn/dht/v1` | 1 | Single request-response per Kademlia RPC (FIND_VALUE / STORE / FIND_NODE); the connection is reused for sequential queries to the same node ([ADR 022 § ALPN and Transport](022-content-discovery.md#alpn-and-transport)) |

A peer MUST NOT open a bidirectional stream beyond the advertised limit (doing so is a protocol violation resulting in `STREAM_LIMIT_ERROR` and connection close). The receiver grants additional credit by sending `MAX_STREAMS` updates as existing streams close.

On `cdn/client/v1` the node also caps each connection at 100 streams in service. It resets a stream past the cap with `RATE_LIMITED` before it reads the request, and it signs no response for it. Thus an over-cap stream does not buffer a request frame or cost a signature.

#### Request rate limiting

The node limits inbound `cdn/client/v1` requests with one token bucket for each peer. The default refill is 100 requests/sec and the default burst is 400. The key is the source iroh `NodeId` on the QUIC connection. The node checks the bucket once per stream, after the stream cap and **before** it reads the request. When the bucket is empty, the node resets the stream with `RATE_LIMITED` ([§ Application error codes](#application-error-codes)) and signs no response for it. A peer that floods past its rate refuses only its own streams.

Operators set the limit under `[serve.rate_limit]`. A rate of `0` turns it off. `cdn/dht/v1` uses the same limiter with its own defaults ([ADR 022 § DHT Rate Limiting](022-content-discovery.md#dht-rate-limiting)).

**Why the node limits unpaid requests.** A request costs the node work before any payment binds it. Most refusals after the node reads the request carry a signed `StreamResponse`. An origin-only node reads the `.meta` header of an unseen hash from its backend before it checks a lane or a payment. An unseen pool or signer costs a chain read. Without a limit, a peer can spend the node's signing capacity, origin requests and RPC quota on requests that never pay.

**Presence-read budget.** A remote origin root (S3, R2, B2 or HTTP) bills each `.meta` read. A flood of random hashes never repeats a hash, so the memo does not bound it. The node therefore gives each remote root a budget for the reads of unseen hashes that unpaid requests cause. The budget is 20 reads/sec for a root that can list, and 200 reads/sec for an HTTP root. The burst is 200 reads. These values are constants.

- While the budget lasts, an unseen hash costs one `.meta` read.
- When the budget is spent, the node lists the `.decdn/{hh}/` prefix of the hash. A hash that the listing does not name is not held, and the node does not read it. The read of a hash that the listing names uses the known-hash read budget below.
- A listing stands for 60 seconds for each page of 1000 keys. While listings complete, the rate of list requests thus does not grow with the root. Until a listing expires, content published after it reads as not held. An origin-only node answers `Declined` for such content.
- A root can have no listing: an HTTP origin, a bucket that refuses list requests, or a prefix longer than 8 pages. When its budget is spent, the node does not look in that root for an unseen hash, and a request that nothing else can serve gets `NotFound` ([§ Error Handling and Retry Semantics](#error-handling-and-retry-semantics)). The node does not memoise this refusal, so a retry can succeed.
- If a new listing fails, the node tries again after 60 seconds. Until then, the last listing stands if it is less than 15 minutes old. An older listing does not stand, and the root then has no listing.
- If a listing does not complete before the origin walk reaches its time limit, the node refuses the hash in the same way. The listing continues, and later requests use it.
- The read of a hash that the node holds, pins or has indexed uses the known-hash read budget, not this one. The reads that the node makes for itself use no budget, and neither does a filesystem root.

An HTTP root has a larger budget because it has no listing. When its budget is spent, the node refuses content that the root can hold.

The node lists only after the budget is spent, because a store bills one list request at about the price of twelve reads, and because a listing hides content that is newer than it.

Each root has two circuit breakers. One covers the reads of a fill. The other covers all presence reads: the reads for unpaid requests and the reads that the node makes for itself. Failed presence reads cannot stop the range reads of paid streams.

**Known-hash read budget.** A requester that knows many published hashes can cause one read for each, at most once per memo TTL while the memo keeps the answer. The memo does not keep all hashes of a large root. Each remote root therefore has a second budget, for the reads of hashes that the node holds, pins or has indexed, or that a listing names. The budget is 2000 reads/sec with a burst of 5000. These values are constants. The two budgets are separate, so a flood of random hashes does not spend the budget of published content.

When the known-hash budget is spent, the node does not look in that root for such a hash, and it does not memoise the refusal. The node still serves a span that its store holds, also when it is origin-only. Any other request ends as for an unseen hash without a listing. So a flood that names many published hashes can stop a node from serving the part of its origin that is not in its store, until the flood passes.

A seated origin reads its backend again before it re-signs an attestation that is past its half-life ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). When a request causes this read, the read uses the same budgets. When they are spent, the node serves with the live attestation that it holds.

**Why these defaults.** One request is one stream, and an honest client opens one stream per pull leg, with up to 100 at once on one connection ([§ Concurrent stream limits](#concurrent-stream-limits)). A discovery open is one stream too, so a fetch spends one request on each candidate before it pays. A node pulling on a cache miss shares one `NodeId` across all its pulls. A requester reads a `RATE_LIMITED` reset as back-off, not as a fault.

**Why NodeId, not signer or IP.** The limiter keys on the connection, not on the voucher signer. A signer key is free to rotate, and a node keeps no per-signer rate memory ([ADR 003](003-payments.md#adr-003-payment-model)). The node keys no limit and no connection count on the source IP. The relay does not show the client address to the node, so an attacker that dials through a relay skips such a limit at no cost. Honest peers behind one NAT share one address, so such a limit refuses them together ([#2505](https://github.com/decdn/decdn/issues/2505)).

**Why no node-wide request limit.** A `NodeId` is free ([ADR 003 § Discovery-open load](003-payments.md#discovery-open-load)). A few peers can thus drain a bucket that all peers share, with streams that carry no request. The node then refuses every honest stream, and the attacker does less work than the node saves. The node instead bounds these resources where a request uses them:

- The presence-read budgets bound the `.meta` reads at each remote origin root.
- Admission batches the chain reads, and reads the pool of a paying client first ([ADR 003 § Pool solvency and the refundable floor `M`](003-payments.md#pool-solvency-and-the-refundable-floor-m)).
- An unpaid stream holds no pin, no load-shed slot and no fill ([§ Unpaid streams](#unpaid-streams)).
- The work pool bounds the connections in service, and each connection has the stream cap and the rate of its peer ([§ Connection lifetime](#connection-lifetime)). A peer that rotates its `NodeId` pays one handshake for each new burst.

The other costs of an unpaid request are the CPU time for its checks and its signed answer, and the upstream work of a miss: a DHT lookup and unpaid opens ([§ Pull-through](#pull-through)). The node has no budget for this upstream work. Each upstream node limits the pulling node as one peer. This limit protects the upstream node, not the pulling node: a flood of misses can spend the rate of the pulling node at its upstream nodes, and they then refuse its honest misses too.

#### Payment lanes and concurrent streams

A single `pool_id` can be shared across concurrent streams on the same connection. Vouchers are cumulative across **all** streams on the lane: the `(pool_id, signer, provider)` triple, the streams from one signer to one node.

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Node

    Note over C,N: Single QUIC connection (cdn/client/v1)

    par Stream 1 (blob A)
        C->>N: StreamRequest {hash_a, pool_id, byte_offset: 0, timestamp_us}
        N->>C: StreamResponse + ChunkData…
    and Stream 2 (blob B)
        C->>N: StreamRequest {hash_b, pool_id, byte_offset: 0, timestamp_us}
        N->>C: StreamResponse + ChunkData…
    end

    Note over C: Stream 1 delivers a whole chunk_bytes chunk
    C->>N: ChunkPreimage {preimage, index} (sent on stream 1)
```

The payer keeps **one `chain_root` and one chain index per lane**. The payer releases one preimage on a stream for each whole chunk (1 MiB, `CHUNK_BYTES`) of that stream's range, ahead of delivery, up to its [credit window](003-payments.md#credit-window). Each preimage is the next index of the lane's one chain. A stream that joins a live lane continues the running chain and MUST NOT open a second root ([ADR 003 § One chain per lane](003-payments.md#one-chain-per-lane)). The delivering node pauses a stream when the stream's credit (`paid − sent` on that stream) cannot cover its next frame. Each stream holds its own credit. A preimage pays one chunk to the stream that carries it, and a voucher pays the stream its `stream_bytes`. The node credits a stream at most the lane payment that no stream has claimed, so the credit of all streams on a lane never exceeds what the lane paid. Credit does not carry from one stream to another.

**Routing differs by proof type.** A `Voucher` is self-describing: it carries a cumulative `amount`, so a higher one supersedes a lower one and arrival order across streams does not matter. That is what makes "sent on any active stream" safe for vouchers. A `ChunkPreimage` carries no amount. Its worth is its depth in the chain, so the node places it by its `index`, not by when it arrives. Two rules make cross-stream interleaving safe, and [ADR 003 § Concurrent Streams](003-payments.md#concurrent-streams) states them in full:

1. **Each stream anchors itself.** A bare preimage does not name its chain, so each stream carries its own `(anchor voucher, chain_root, verified, tip)`, seeded from the `chain_root` voucher that anchors it (`verified = 0`, `tip = chain_root`). The epoch's root voucher MUST precede that stream's preimages for that epoch. The payer sends it immediately before the stream's first reveal, not at stream open. A stream that makes no reveal sends no anchor voucher: its closing voucher is its only voucher. After a rollover, the payer sends the new-root voucher on **each** stream immediately before that stream's next reveal. The payer does not send it on one stream and rely on the node to propagate it. QUIC orders messages within a stream. So each stream reads its old-chain preimages against its own old root before its own roll voucher arrives. A fast stream that has adopted `R₂` cannot strand a sibling still finishing `R₁`. A preimage on a stream with no anchor is rejected `UnanchoredPreimage`. Re-sending a voucher the node already holds is free: a metering voucher at or below the watermark is already-satisfied, and it pays no whole chunk ([ADR 003 § Concurrent Streams](003-payments.md#concurrent-streams)).
2. **The deepest preimage wins, per stream.** The node ignores `index ≤ verified` without hashing, and otherwise accepts when `keccak^(index − verified)(preimage)` reaches that stream's `tip`. The one-byte index bounds the walk at 255 hashes. A fast stream may skip indexes a slower one has not reached.

The lane's claim is the **maximum** of the highest signed `amount` and each stream's `anchor amount + verified × chunk_price`, never a sum, because a rollover voucher already folds the retired chain into its own `amount`.

The payer has one voucher-signing and chain-advancing task per lane that all its streams share, not an independent chain per stream. It serializes the chain index and the rollover decision while bytes stream concurrently. Per-stream anchoring places preimages; it does not shard the money.

#### Connection lifetime

- Connections remain open while any stream is active (on-chain pool closure does not affect connection lifetime).
- **Idle timeout:** 30 seconds after the last stream closes and no unacknowledged vouchers remain in flight. A connection on which no proof has credited the lane closes 3 seconds after its last stream closes ([§ Unpaid streams](#unpaid-streams)). Endpoints SHOULD send periodic QUIC PING frames when otherwise idle, with a default interval of 10 seconds (below the idle timeout) to prevent NAT middleboxes from dropping the mapping.
- **Handshake flood.** An unfinished handshake takes no pool slot, but it costs the node connection state and one TLS signature. Its sender can forge the source address. Two constants bound this cost:
  - **Deadline.** The node closes a handshake that does not complete in 10 seconds. The QUIC idle timeout is not sufficient: each packet from the sender starts it again, and the sender can make valid first-flight packets without an answer from the node.
  - **Cap.** The node holds at most 3000 open handshakes from unproven direct addresses. It answers each further attempt with a QUIC `Retry` ([RFC 9000 § 8.1.2](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.1.2)), for which it keeps no state. An honest dialer returns the token, which proves its address, and the node accepts it. A forged source address does not receive the token.

  The node refuses no attempt because of the cap, so a flood that fills the cap does not lock out honest dialers. While the cap is full, a dial to two direct addresses at the same time can fail, because each token is valid for one address only. The dialer can then dial again. The cap does not count an attempt with a proven address, or an attempt through a relay, which authenticates its sender. An attacker that uses its own addresses or a relay can thus start more handshakes, and only the deadline bounds them.
- **Connection pools.** The node bounds its connections with two pools of `security.max_concurrent_handlers` slots each (default 256): a work pool and an idle pool. A connection holds a work slot while it has work: its window for the first stream, each stream in service, and the short idle before a close. A connection that the node keeps open between streams moves to an idle slot, and moves back to a work slot when its next stream arrives. Thus at most twice the cap of finished connections are open, and only the connections that hold a work slot read frames. Warm connections do not refuse new clients. Both ALPNs use the same pools.
- **Idle pool full.** A `cdn/client/v1` connection with a crediting proof and no active stream waits in the idle pool. When the idle pool is full, the connection keeps its work slot. It closes 3 seconds after its last stream closes, with the reason `idle-full`. If a stream arrives first, the node serves it and tries the idle pool again when the stream ends. When a stream arrives on an idle connection and the work pool is full, the node preempts a work slot as for a new connection. If no slot qualifies, the node closes the connection with `RATE_LIMITED` and the reason `global-full`, and the requester dials again.
- **Work pool full.** A connection is shielded while a stream that a voucher or a preimage reveal credited is in service and is not stalled ([§ Stalled streams](#stalled-streams)). When the stream ends, the shield stays for the waits that the stream still had paid for, at most 3 s. A connection on which the node serves a free stream ([§ Quote rules](#quote-rules)) is shielded for its life. When a new connection arrives and the work pool is full, the node looks at the unshielded connections that have held their work slots for 3 s or more. It takes the connection that has been without protection the longest: since its first 3 s ended, or since its shield ended. Thus a connection that paid a moment ago goes after the unpaid ones. The node gives that slot to the new connection and closes the other one with `RATE_LIMITED` and the reason `preempted`. If no connection qualifies, the node refuses the new connection with `global-full`. The node never preempts a shielded connection or a connection in the idle pool. Thus unpaid and stalled connections cannot hold the work pool against new clients. To keep a slot, an attacker must dial a new connection, with a full handshake, for each slot every 3 s, or pay for at least 1 MB for each slot every 6 s. Time that a stream waits for a fill is not in this price ([§ Stalled streams](#stalled-streams)).

### Error Handling and Retry Semantics

A node signals a stream failure by returning a `StreamError` code. The three open-time refusal classes ride in the initial response (`StreamResponse { ok: false, error: ... }`, transitioning `AwaitingResponse → Failed`). When the node defers funding admission to the first voucher ([§ Admission](#admission)), an admission refusal rides in a `StreamError` message after `ok: true` and before any `ChunkData`, with the same class. The payment-side code (`VoucherRejected`) rides mid-stream in a `StreamError` message (transitioning `Streaming → Failed`). The lifecycle position is set by when the rejection becomes diagnosable. See [`VoucherRejected` semantics](#voucherrejected-semantics) below and the [Stream Lifecycle State Machine](#stream-lifecycle-state-machine).

`StreamError` has four variants, in this discriminant order:

| # | Variant | Meaning |
| --- | --- | --- |
| 0 | `NotFound` | This node cannot serve the request now. Try other nodes; this node may answer differently later |
| 1 | `Declined` | This node will not serve this hash or request during this fetch |
| 2 | `Unfunded` | This node will not serve this request at the requester's current pool deposit or signer capability |
| 3 | `VoucherRejected { reason, bundle }` | Mid-stream payment-proof rejection. `reason` is a `VoucherRejectReason`. `bundle` is an optional `WatermarkBundle` |

`WatermarkBundle` holds, in order: `amount` (`u64`, the node's cumulative accepted amount on the lane), `chain_root` (32 bytes, zero if none), `verified_index` (`u8`, the deepest chain index the node has verified under that root), `tip` (32 bytes, the preimage at `verified_index`, zero if none), `chunk_price` (`u64`) and `last_signature` (the 65-byte `r‖s‖v` of the signer's own last-accepted voucher).

#### Open-time refusal classes

A node has many reasons to refuse a stream. The wire carries only the three classes, because a requester acts on the class and never on the reason. The node keeps its finer reason in its own metrics ([Appendix: Observability](appendix-observability.md#appendix-observability-and-metrics)). No client reads them.

Every refusal scopes to the node that sent it, for the current fetch. A requester never ends a fetch on the word of one node. A requester classifies a refusal from the code alone, with no chain read. [ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail) gives the outcome of a fetch whose every candidate refuses.

| Class | Meaning to the requester | Node reasons |
|---|---|---|
| `NotFound` | Try other nodes. Rediscovery can return this node, and it can serve later. | Cache miss. Load shed, on a hit or on a miss. A low free disk, on a miss. A stalled stream that a loaded node ends for a new one, or a node with a low disk ends, mid-stream ([§ Stalled streams](#stalled-streams)). A spent presence-read budget ([§ Request rate limiting](#request-rate-limiting)). Chain reads stale past the grace window ([ADR 011 § Serving while chain-stale](011-content-takedown.md#serving-while-chain-stale)). Pull-loop guard ([ADR 037 § Node serving](037-regional-proxy-warming.md#node-serving-window-paced-pull-through)). Unknown lane. A failed binding or lane-ownership proof. A pool or signer check that the node cannot complete because its RPC faults. No upstream route at or below the node's buy ceiling ([ADR 041](041-refuse-to-serve.md#no-route-is-a-valid-outcome)). The node's own upstream fill ends with "funding needed": the funding problem is the node's, not the requester's. A pool with no on-chain record, or a `Closed` pool: the node cannot tell either from an RPC fault or from a pool that its chain view has not caught up with ([ADR 003 § Funding recovery](003-payments.md#funding-recovery)). |
| `Declined` | Remove this node from the candidates for this hash for the rest of the fetch. | A foreign namespace that the node does not relay ([ADR 002 § Retrieval by namespace](002-content-addressing.md#retrieval-by-namespace)). A `payment_pool` that the node does not accept ([§ Payment pool routing](#payment-pool-routing)). A range of a blob that this node fills from another node, which it cannot land without holding more than `max_blob_size` of the blob (**`max_blob_size` enforcement** below). A hash on a regional notice list that the node follows, or on the local denylist ([ADR 011 § StreamRequest Response](011-content-takedown.md#streamrequest-response)). An internal error. A hash for which the node holds no live origin attestation ([§ Serving rule](#serving-rule)). A range that starts at or past the proven size of the blob. A blob that the node withdrew: an operator evict, or a quarantine of corrupt bytes ([ADR 040](040-cache-policy.md#pinning-durable-operator-evict-and-the-open-stream-pin-stay-engine-enforced)). |
| `Unfunded` | Park this node at the current funding for the rest of the fetch. It is asked again only after a funding recovery step ([ADR 003 § Funding recovery](003-payments.md#funding-recovery)). | The pool's remaining deposit minus the node's floor `M` cannot price one chunk. The signer's `cap − spent` is below the serve floor. The signer has no on-chain registration, and the request presents no capability that the node can register. The signer's capability has expired ([ADR 003 § Revocation](003-payments.md#revocation)). The pool is `Closing` ([ADR 003 § Pool solvency](003-payments.md#pool-solvency-and-the-refundable-floor-m)). |

**`Unfunded` is gated on a proven requester.** The node speaks `Unfunded` only to a requester that passed the lane-ownership proof: it holds a lane on this node or presents a verified capability for the pool. Any other requester gets `NotFound` for the same state. So a requester cannot tell "no such content" from "this pool cannot pay", and pool and signer state stay unmappable off the wire ([ADR 003 § Pool solvency](003-payments.md#pool-solvency-and-the-refundable-floor-m)).

**A withdrawn blob gets `Declined`.** A node withdraws a blob by an operator evict or by a quarantine of corrupt bytes. An `ok: true` answer followed by a later refusal is not a fault. Capacity eviction does not withdraw a blob while a paid stream on it is open ([§ Unpaid streams](#unpaid-streams)).

#### `VoucherRejected` semantics

`VoucherRejected` is delivered **mid-stream**, not as an initial response. By the time a node can reject a voucher, the stream has already transitioned `AwaitingResponse → Streaming` via `StreamResponse { ok: true }` and the client has sent at least one proof. On rejection the node sends a `StreamError` message carrying `VoucherRejected { reason }`, transitioning the stream `Streaming → Failed`. The node then closes the QUIC stream cleanly, with **no QUIC stream reset and no application-error close code**. This keeps the rejection reason for client diagnostics and lets the payer tell a payment rejection from a network failure. One case differs: if the client leaves no room for the message for 2 s, the node resets the stream with `RATE_LIMITED`, and the client does not get the reason.

The other `StreamError` variants are the open-time refusal classes. They ride in the initial `StreamResponse { ok: false, error: ... }`, or in a `StreamError` message before any `ChunkData` when admission refuses at the first voucher or the fill cannot run. `NotFound` also ends a stalled stream after admission ([§ Stalled streams](#stalled-streams)), and `Declined` ends a fill that reaches `max_blob_size`. `VoucherRejected` is the only variant that never comes before admission.

**A mid-stream rejection also scopes to its node.** The funding reasons `PoolExhausted`, `SpendingCapExhausted`, `SignerCapExhausted`, and `CapabilityExpired` act as `Unfunded` from that node, once any watermark self-heal below fails. Every other reason that no bundle heals acts as `Declined` from that node. The requester reports the reason in the fetch result, and the final error of a fetch that every node declined names the reasons it collected ([ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail)). A dishonest node can send any reason, so no reason ends the fetch on its own.

`VoucherRejectReason` has these variants, in this discriminant order. [ADR 003 § Off-chain Voucher Rejections](003-payments.md#off-chain-voucher-rejections-wire-encoding) maps each reason to its on-chain counterpart, where one exists.

| # | Reason | Cause | Bundle |
|---|---|---|---|
| 0 | `BadSignature` | The signature is malformed: corrupted bytes, non-canonical `s`, or invalid recovery id | No |
| 1 | `WrongSigner` | The signature is well-formed but recovers to an address other than the voucher's authorized signer | No |
| 2 | `WrongPool` | `pool_id` does not match the stream | No |
| 3 | `WrongProvider` | `provider` names another node. A node redeems only its own lane | No |
| 4 | `AmountRegression` | A proof that does not advance the lane, whose share costs more than the lane's unclaimed money; or a stream whose proof budget is spent while its credit does not cover its next frame. A stale proof that the unclaimed money pays is already-satisfied | Yes, when the node holds a voucher of the lane |
| 5 | `SpendingCapExhausted` | The voucher exceeds the signer's remaining spending cap | Yes |
| 6 | `CapabilityExpired` | The signer's capability has passed its expiry by the node's local clock plus its expiry margin. The node checks on every voucher and preimage; settlement gates on `block.timestamp` | No |
| 7 | `PoolExhausted` | The pool's remaining deposit, minus the refundable floor `M`, can no longer fund the next chunk; or the pool is `Closing` or closed. Sent only after capability ownership is proven | No |
| 8 | `SignerCapExhausted` | The signer's shared on-chain cap minus spent headroom, across every provider, can no longer cover a serve floor; or the pool is open and the node has dropped the stream's lane. Sent only after capability ownership is proven ([ADR 003 § Pool solvency](003-payments.md#pool-solvency-and-the-refundable-floor-m)) | No |
| 9 | `BadPreimage` | The released value does not hash to the stream's deepest verified preimage in `index − verified` steps | No |
| 10 | `ChainIndexZero` | `index == 0` | No |
| 11 | `UnanchoredPreimage` | A preimage arrived on a stream that holds no anchor | No |
| 12 | `ChunkPriceMismatch` | The voucher's `chunk_price` is not the node's quoted `rate_per_mb`, or is non-zero on a sealed voucher (`chain_root == 0`) | No |
| 13 | `Underpaid` | The voucher advances the lane, but leaves less unclaimed money than its `stream_bytes` cost at the quoted `rate_per_mb` | Yes |
| 14 | `UnderFold` | At or above the signed anchor, the voucher names a `chain_root` other than the live one, but its `amount` does not fold the live chain's verified frontier. At exactly the anchor, only a voucher that opens a chain qualifies | Yes |

The ordering and fold guards (`AmountRegression`, `UnderFold`) have no on-chain counterpart: on-chain redemption is cumulative, so a stale voucher pays `0`. They keep the node's own off-chain ledger consistent ([ADR 003 § Redemption and Close](003-payments.md#redemption-and-close)). There is no price-floor reject reason: the pool settles a voucher in full at the price the voucher signs ([ADR 003 § Pool price and bytes](003-payments.md#pool-price-and-bytes)). A node-side fault while the node advances the watermark carries no reject reason: the node aborts the stream cleanly, and the signer resends the same voucher on a fresh stream ([ADR 003 § Off-chain voucher state persistence](003-payments.md#off-chain-voucher-state-persistence)).

**Watermark bundle (self-heal on regression, exhaustion, underpayment, and under-fold).** A delegated signer, one issued a capped capability by a pool owner, cannot reconstruct its off-chain lane watermark from the contract: a lane records nothing until its first redemption. On the four reasons marked "Yes" above, the node attaches a `WatermarkBundle` with its true cumulative `amount` plus `last_signature`. Three gates keep the bundle from leaking a watermark or corrupting signer state:

- **Node attaches it only when the rejected voucher's signature recovers to the pool's authorized `signer`.** The node verifies the signature against the lane's pinned signer before any watermark check. A wrong-key voucher is rejected `WrongSigner` and never reaches the bundle, so a party who guessed the chain-derivable `poolId` gets no bundle. A `ChunkPreimage` carries no signature of its own, but the node places a reveal only on a stream that a verified voucher anchored, so that voucher already proves the signer. A spent proof budget attaches the bundle under the same gate, because every proof the budget counted was a signer-verified voucher or a reveal placed against such an anchor. `BadPreimage` is a hash-chain mismatch that a payment watermark cannot repair, so it stays terminal.
- **Signer trusts it only when `last_signature` recovers to its own signing key** over the bundle's `(poolId, provider, amount, chain_root, chunk_price)`: the full voucher, since that is what the signature covers. The bundle rides in an unsigned `StreamError`, so its numeric fields are otherwise attacker-controllable. Without this gate a malicious upstream could return an inflated `amount` and induce the signer to over-sign toward its cap. Because `last_signature` is the signer's own prior signature, only an amount the signer itself already authorized passes.
- **Signer trusts `verified_index` only when `tip` proves it:** `keccak^verified_index(tip) == chain_root`. No signature covers the index, and the signer folds `verified_index × chunk_price` into the amount it re-signs. A node reporting 255 where the signer released 3 would otherwise collect 252 chunks it never delivered. A preimage is unforgeable, so hashing it forward to the root that the signer's own signature covers turns the index from a claim into a proof. A bundle that fails it is not resumable.

On a passing bundle the signer re-seeds its payment ledger to the node's lane watermark, chain state included, so it folds `verified_index × chunk_price` into the amount it re-signs. It re-signs from the next cumulative `amount`. The blob fetch resumes from its existing `byte_offset`. Resumes are bounded per stream. The ledger never moves down. A signer whose ledger is ahead of the node, for example after a voucher that the node did not read, needs no recovery: each voucher that it signs next pays for its bytes and more, so the node accepts it.

**A rejection with no bundle proves nothing.** A node that lost its record of a lane knows what the chain paid on it, and holds no voucher that proves it ([ADR 003 § A lane with no record](003-payments.md#a-lane-with-no-record)). It rejects `AmountRegression` with no bundle. The payer then checks the chain itself: it reads `getWatermark` for the lane one time, under a timeout, and the streams that share the lane share the read. The payer compares the paid amount with the lowest amount that a proof of the rejected stream can state. That is the signed anchor of the lane, and not its whole claim: a stream that joins a live chain states the anchor again, without the reveals on top of it. If the chain paid more than that, the payer retries from the larger of its own claim and the paid amount, with a new root. If the chain paid no more, or if the payer has no chain access, the ledger does not move, and the rejection ends the use of that node. If the read fails, nothing is known about the claim of the node. The ledger does not move, the payer uses its other sources, and it holds nothing against the node. The next stream to that node reads the chain again. The payer signs above its own ledger only on its own signature or on its own chain read, never on a number that a node states. Every other rejection with no bundle stays terminal.

**Retry semantics by reason:**

| Reason | Client action |
|---|---|
| `BadSignature` | Client signing bug, key mismatch, or wire corruption. Do not retry this node; report the reason. |
| `WrongSigner` | Client bug. Do not retry this node; report the reason. |
| `WrongPool` | Client bug (`pool_id` mis-bind). Do not retry this node; report the reason. |
| `WrongProvider` | Client bug: the voucher named a different node. Do not retry this node; report the reason. |
| `AmountRegression` | The signer's watermark trails the node's watermark ([ADR 003 § Concurrent Streams](003-payments.md#concurrent-streams)). Re-seed to the node's lane watermark from the authenticated `WatermarkBundle`, chain state included, and reissue from the next cumulative `amount`. If the ledger already covers the bundle, a sibling stream re-seeded first: retry from the ledger as it is. Without a bundle, read what the chain paid on the lane, and re-seed to nothing higher. **Bounded retries per stream.** |
| `SpendingCapExhausted` | The signer's remaining spending cap is exhausted ([ADR 003 § Redemption and Close](003-payments.md#redemption-and-close)). The node holds the presented cap ([ADR 003 § Capability delegation](003-payments.md#capability-delegation)). The signer cannot raise its own cap. If the authenticated bundle heals the ledger, retry. Otherwise the rejection acts as `Unfunded` from this node ([ADR 003 § Funding recovery](003-payments.md#funding-recovery)). The recovery capability names a new signer key, or the same key with a larger cap and no earlier expiry. |
| `CapabilityExpired` | The signer's capability has passed its expiry, or lies within the node's expiry margin ([ADR 003 § Revocation](003-payments.md#revocation)). The signer cannot extend its own grant. The rejection acts as `Unfunded` from this node ([ADR 003 § Funding recovery](003-payments.md#funding-recovery)). The recovery capability names a new signer key, or the same key with a later expiry and no smaller cap. |
| `PoolExhausted` | The rejection acts as `Unfunded` from this node ([ADR 003 § Funding recovery](003-payments.md#funding-recovery)). |
| `SignerCapExhausted` | The signer cannot raise its own cap. Not watermark-gated. The rejection acts as `Unfunded` from this node ([ADR 003 § Funding recovery](003-payments.md#funding-recovery)). If the node dropped the lane, only a capability from the owner or an active issuer recovers it. |
| `BadPreimage` | A payer bug: a wrong seed, a wrong chain, or a mis-derived index. Do not retry this node; report the reason. |
| `ChainIndexZero` | A payer bug. Do not retry this node; report the reason. A chain that runs out of indexes is not this reason: the payer rolls to a fresh `chain_root` before it reaches the end. |
| `UnanchoredPreimage` | Not a fatal error. **Send the current root voucher on this stream, then resend the preimage.** A metering voucher at or below the watermark is already-satisfied and pays no whole chunk, so the resend costs nothing. Bounded retries per stream. |
| `ChunkPriceMismatch` | A payer bug: the price is fixed for a node's lifecycle, so re-read the quoted `rate_per_mb` from the `StreamResponse` and re-sign. Do not retry with the same price. |
| `Underpaid` | The signer signed from a ledger that trails the node's. If the `WatermarkBundle` authenticates and is ahead of the ledger, re-seed to it and retry. If the ledger already covers it, retry as for `UnderFold`. Without a bundle (the lane has no accepted voucher yet), the signed price is below the quote: do not retry this node; report the reason. **Bounded retries per stream.** |
| `UnderFold` | The signer's ledger trails the node's. If the `WatermarkBundle` authenticates, re-seed to it with `verified_index` folded in, and reissue from the next cumulative `amount`. Concurrent streams on the lane get the same bundle. If the ledger already covers the bundle, one of two cases applies. A sibling stream healed the lane from this bundle or a later one: retry without a change. Otherwise the ledger holds a chain root that the node never adopted: fold the ledger to its settlement value, drop that chain, and reissue with a new root. **Bounded retries per stream.** |

These per-reason rules apply only to `VoucherRejected`. The open-time refusal classes follow [Open-time refusal classes](#open-time-refusal-classes) above and the **Retry behavior** below.

Like all `StreamError` codes, `VoucherRejected` is **unsigned** and is not used as on-chain evidence. A malicious node could falsely return `VoucherRejected` to refuse delivery. That has the same effect as a `Declined` or `Unfunded` refusal from that node, and the same redundancy mitigates it: the requester moves to other candidates.

**`max_blob_size` enforcement:** A node sets a `max_blob_size` limit for each blob, by default 50 GB or the cache size, whichever is smaller. The limit bounds how many bytes of one blob the node holds, not the offsets it serves, so one large blob does not evict many small blobs.

- **Own origin.** The node serves a blob of any size from its own origin. Past `max_blob_size` held bytes, it verifies each further chunk group against `H` and forwards it without storing it (origin pass-through). The stream continues with no refusal, and it advertises every blob of its origin.
- **Pull-through.** On a pull from another node, the node pays for each byte, so it holds at most `max_blob_size` of the blob, plus at most one pull leg per concurrent pull. When a missing byte would push past the limit, the node sends the bytes that arrived and stops the stream with a mid-stream `StreamError::Declined`. A node that fills from another node, holds `max_blob_size` of the blob, and does not hold all of the requested range answers `Declined` at open.

The node never checks the offset or the end of a range against `max_blob_size`. A node that lacks a blob it would pull refuses a discovery open at once, so a pulling node never advertises a blob before it holds it.

**Retry behavior:**

1. On `NotFound` or a connection failure, the requester moves to its other candidates. Rediscovery can return the same node later.
2. On `Declined`, the requester does **not** ask the same node again for the same hash during this fetch. `max_blob_size`, the followed regional lists and the local denylist are per-node, so a different node may accept the blob. On `Unfunded`, the requester asks the same node again only after a funding recovery step.
3. The requester orders its candidates by its own selection policy ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). It ends the fetch only when the candidate set is exhausted ([ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail)).
4. The requester bounds the time to first byte and the steady-state throughput of a stream as local policy, and moves to the next candidate from the last verified byte when either bound fails. A pause at the credit-window boundary while the requester still owes the covering proof is not a sender stall. Neither bound affects reputation, because neither says anything attributable about the peer.

The error code is **not** covered by `operator_sig`. It is informational only.

### Stream Lifecycle State Machine

#### Per-stream states

One instance per `StreamRequest`:

```
AwaitingResponse ──StreamResponse{ok: true}──► Streaming
       │                                            │
       │ StreamResponse                             ├── ChunkData ──► Streaming (loop)
       │ {error}                                    ├── StreamEnd ──► Completed
       │ or timeout                                 └── StreamError ──► Failed
       ▼
    Failed
```

**Transition rules:**

- **Proof-before-response:** Receiving a `Voucher` or a `ChunkPreimage` on a stream that has not yet received its own `StreamResponse` is a protocol error; that stream MUST be closed. Proofs on other streams sharing the same lane are unaffected: the rule is per-stream, not per-lane.
- **Frame size:** The sender chooses each `ChunkData` payload length, from 1 byte up to one `CHUNK_BYTES`. The frame that carries it is at most `MAX_CHUNK_FRAME` ([§ Frame ceilings](#frame-ceilings)). Frames are not uniform, and receivers MUST accept any non-empty payload up to `CHUNK_BYTES`, including a shorter frame at stream end. Nothing on the wire carries the choice. A sender MUST NOT let one frame cross a `CHUNK_BYTES` boundary: both sides meter the same frame sequence, and a straddling frame moves the payer past the boundary, which settles as a signed residual voucher in place of the hash-chain preimage.
- **Non-empty chunk:** Senders MUST NOT emit a zero-length `ChunkData` (a blob with no bytes goes straight to `StreamEnd`), and receivers MUST reject one as a protocol error. The floor makes every frame a unit of progress: an empty frame advances neither the byte count nor the voucher accounting, so an unbounded run of them would drive a receive loop without delivering anything. It also keeps the bytes that a requester counts for its throughput bound equal to delivered content.
- **Payment pacing:** The node sends a frame only against the stream's credit (`paid − sent` on that stream). It pauses a stream when the credit cannot cover the next frame. Delivery resumes when a proof on the stream restores the credit: a `ChunkPreimage` pays one chunk, and a `Voucher` pays its `stream_bytes`. A new stream sends no byte until its own first proof arrives. The payer pays ahead up to its [credit window](003-payments.md#credit-window), floored at one `CHUNK_BYTES` (1 MiB) plus one chunk group.

#### Per-lane voucher coordinator

One instance per lane, `(pool_id, signer, provider)`, shared across the lane's streams:

```
Active ──voucher deficit──► VoucherPending ──Voucher received──► Active
   │                                               │
   └──── all streams done ────► Closed             └── timeout ──► Closed
```

Money is cumulative across all streams on the lane. Credit belongs to each stream ([ADR 003 § Credit Window](003-payments.md#credit-window)). Each stream additionally holds its own chain anchor `(chain_root, verified, tip)`, so a preimage is placed against the chain that stream was anchored to, while the money stays lane-cumulative.

### Serialization

All protocol messages use [postcard](https://docs.rs/postcard): compact, no-std friendly and serde-based. It is standard in the iroh ecosystem, so the protocol adds no second serialization dependency. Postcard is positional: it encodes fields in declaration order, with no field tags and no schema version. A QUIC byte stream has no message boundaries, so every message is framed.

#### Wire framing

Every message on every stream, on both ALPNs, is one frame:

```
┌─────────────────────┬──────────────────────────────┐
│ varint(len)         │ postcard_bytes[0..len]       │
│ (1–5 bytes)         │ (protocol enum + payload)    │
└─────────────────────┴──────────────────────────────┘
```

The length is a postcard varint (`u32`, continuation-bit encoding). The receiver reads the length, checks it against the ceiling of the read, allocates, reads exactly `len` bytes, and decodes the protocol enum from that slice.

`StreamRequest` and `StreamResponse` carry an extension: a second postcard value after the enum value in the same frame (`StreamRequestExt`, `StreamResponseExt`). A frame with no bytes after the enum value carries the default extension, with every optional field absent. Every other `cdn/client/v1` message has no bytes after the enum value. `FindValueResponse` in `cdn/dht/v1` carries an extension with no fields.

#### Frame ceilings

Each read has a frame ceiling. The receiver refuses a length prefix above the ceiling before it allocates, and it does not wait for the payload. A sender MUST NOT send a frame above the ceiling of the read that receives it. The ceilings are protocol constants, not operator settings: a receiver that refuses a legitimate frame breaks the protocol for its peers.

| Ceiling | Value | Reads | Largest legitimate message |
| --- | --- | --- | --- |
| `MAX_CLIENT_CONTROL_FRAME` | 4 KiB | `StreamRequest`, `Voucher` and `ChunkPreimage`, which the node reads | `StreamRequest` with a binding, a capability and a payment pool: 474 B |
| `MAX_STREAM_RESPONSE_FRAME` | 8 KiB | `StreamResponse`, which the payer reads | `StreamResponse` with a full size proof, an origin attestation, a full coverage and 8 payment pools: 6,290 B. The widest refusal is 1,952 B |
| `MAX_CHUNK_FRAME` | 1,048,580 B | Every node → payer frame after `StreamResponse` | `ChunkData` with one `CHUNK_BYTES` payload |
| `MAX_DHT_FRAME` | 72 KiB | Every `cdn/dht/v1` read, request and response | `BatchStoreRequest` with 192 entries, each with a full coverage and origin attestation: 64,931 B. The widest response is a full `FindValueResponse`: 17,575 B |

The sizes use 65-byte EOA signatures (every signature on the wire is one), full-width varints, 193-byte coverages and 170-byte pool accounts. A message that needs more than its ceiling is a wire change that updates the ceiling and this table together. `ChunkData` payloads are sender-sized, so the frame length is what delimits one payload from the next, and `MAX_CHUNK_FRAME` is the only ceiling on a payload.

**Memory bound.** Inbound connections use QUIC receive windows of 128 KiB per stream and 1 MiB per connection. A peer never sends bulk data on a connection that it opens to a node. The node receives bulk data only on the `cdn/client/v1` connections it dials to pull from an upstream, which use 16 MiB per stream and 64 MiB per connection, and it keeps at most 64 MiB of unacknowledged sent data on one connection. With the connection pools at the default cap of 256 ([§ Connection lifetime](#connection-lifetime)), stalled peers pin at most 512 MiB of unread transport data (512 connections × 1 MiB), 200 MiB of `cdn/client/v1` reader buffers (256 × 100 streams × 8 KiB) and 18 MiB of `cdn/dht/v1` reader buffers (256 × 72 KiB). A peer must send these bytes to pin them, so the cost grows with its bandwidth. An operator with less memory lowers `security.max_concurrent_handlers`. The value `0` removes the caps and with them this bound. Unfinished handshakes are not in this bound ([§ Connection lifetime](#connection-lifetime)).

#### Protocol enums

Each ALPN has one top-level enum that wraps every message of the protocol. It is the outermost postcard value in a frame. Postcard encodes the variant as a varint discriminant in declaration order (one byte for 0-127):

| # | `cdn/client/v1` (`ClientMessage`) | `cdn/dht/v1` (`DhtMessage`) |
| --- | --- | --- |
| 0 | `StreamRequest` | `FindValue` |
| 1 | `StreamResponse` | `FindValueResponse` |
| 2 | `ChunkData` | `BatchStore` |
| 3 | `Voucher` | `BatchStoreAck` |
| 4 | `ChunkPreimage` | `FindNode` |
| 5 | `StreamEnd` | `FindNodeResponse` |
| 6 | `StreamError` | |

A receiver that reads an unknown discriminant closes that stream with `UNSUPPORTED_MESSAGE` (`0x01`). The connection and its other streams are unaffected. A change to a message shape, an enum order or a signed field set changes every side in the same release.

#### Signed and unsigned fields

A signed message holds its signed fields in an inner body, and the signature is an EIP-712 typed-data signature over that field set, not over postcard bytes. So where an unsigned field sits on the wire has no bearing on the signature. `StreamResponse` is the body `{hash, ok, rate_per_mb, timestamp_us}` and `operator_sig`. Its unsigned fields sit in `StreamResponseExt`: `outcome` (`Served(size_proof)` or `Refused(error)`), `origin_attestation`, `coverage` and `payment_pools` (at most 8). An unsigned field is a fact only when a proof that the receiver checks makes it one: `size_proof` proves the size against the signed `hash`, so it needs no signature. Its decode bounds the proof at 4,480 bytes. A `StreamResponse` with `ok = true` must have a served outcome, and a receiver refuses one that does not. An invariant that relates a signed field to an unsigned one, such as `ok` against `outcome` or `coverage`, needs both halves, so a receiver checks it after it decodes both.

#### Application error codes

QUIC application error codes on both ALPNs:

| Code | Name | Meaning |
| --- | --- | --- |
| `0x00` | `NO_ERROR` | Normal stream or connection close. Also used for transport-level conditions that are not protocol faults: read timeout, short read, peer reset, mid-frame EOF. A peer that observes `0x00` after a partial exchange MUST NOT apply the protocol-fault treatment of `0x03`. |
| `0x01` | `UNSUPPORTED_MESSAGE` | Received an unknown protocol enum variant. |
| `0x02` | `MESSAGE_TOO_LARGE` | Received a length prefix above the frame ceiling of the read. The node sends it when it refuses a request read. A reader that refuses a later frame on an open stream ends the stream without this code. |
| `0x03` | `MALFORMED_MESSAGE` | The frame failed decoding: a postcard or varint error. Transport read failures (truncation, peer reset) are `0x00` instead. The node also sends it for a client binding that fails to verify ([§ Client identity binding](#client-identity-binding)), and for a `BatchStoreRequest` over 192 entries or a malformed coverage ([§ Coverage consistency](#coverage-consistency)). |
| `0x04` | `TIMESTAMP_SKEW` | The request's `timestamp_us` differs from the node's clock by more than 30 seconds ([§ Signer binding](#signer-binding)). The node sends it as `RESET_STREAM` on `cdn/client/v1`, before it signs anything. The usual cause is the requester's clock; if only one node refuses, that node's clock is wrong. Peers MUST NOT apply the `0x03` treatment to it. A pulling node records no reputation outcome for it and suppresses the `(peer, hash)` pair for a short window. |
| `0x10` | `RATE_LIMITED` | A concurrency cap or a rate limiter refused the connection or the stream, or a node ended a stalled stream in a write or a stalled connection, under load or on a low disk ([§ Stalled streams](#stalled-streams)), or a client left no room for the last message of a stream. A node that sheds a whole connection sends `CONNECTION_CLOSE`, with a short layer label in the reason bytes (for example `global-full`, `per_peer`) so peers can pick a backoff. A node that sheds one stream on an open connection sends `RESET_STREAM`, which carries no reason bytes. Peers SHOULD back off before reconnecting, and MUST NOT treat it as a protocol error. A pulling node records no reputation outcome for it, as for a `NotFound` refusal. It asks the peer again after a short wait, or suppresses the `(peer, hash)` pair for a short window. |

Endpoints SHOULD deliver these codes via `RESET_STREAM` / `STOP_SENDING`, so that other streams on the same connection are unaffected. An ALPN that guarantees one stream per connection MAY also send the code in `CONNECTION_CLOSE`, so the peer sees a deterministic code even when a stream reset races connection teardown. ALPNs that multiplex streams MUST NOT send these codes at the connection level, except `RATE_LIMITED` for a shed connection. Codes `0x00`-`0x0F` are protocol-level; other codes use `0x10` and above.

## Consequences

### Positive

- ALPN separation lets a single iroh `Endpoint` dispatch all connection types without ambiguity.
- Discovery and delivery share one stream and one connection. Discovery opens run in parallel before the requester commits, and the discovery stream of the winner is its first paid leg, so a fetch pays no slow node and no second open.
- `StreamResponse` carries no route hint of any kind, so the backend topology of origin-backed nodes stays hidden. The origin attestation names the seated origin operator and one namespace of the hash, and nothing about its backend ([ADR 017 § P-24](017-privacy.md#disposition-summary)).
- The delivery protocol is self-enforcing: payment and data flow are coupled by design, and `byte_offset` makes failover a resume, not a restart.
- QUIC stream multiplexing allows concurrent blob requests to the same node over one handshake, and a shared `pool_id` lets the owner open one pool for any request volume and any number of nodes. Each node redeems its own `(pool_id, signer, provider)` lane.
- Length-prefixed frames with per-read ceilings bound the memory that a stalled peer can pin before any allocation.

### Negative

- The path RTT does not time the connect, because iroh's NAT traversal on a first connection adds time that the paid stream does not see. A peer still on the relay reads its relay RTT, which can be high. That RTT decides only which waiting holder gets the next free lane, and a client records the RTT again after its lanes run.
- A node under load can answer discovery opens quickly but deliver slowly. Path RTT is necessary but not sufficient; reputation provides the longer-term signal.
- Each candidate in a discovery round signs an answer and, when it serves, sends a size proof, though only one candidate gets paid. The request rate limit bounds this unpaid work for each peer.
- An unpaid stream holds no pin, so capacity eviction can remove its blob before the first credit. A payer sends its first voucher and its first reveal together, so this window is about one round trip.
- Frame size is a node-local choice, so a serve path buffers to its target size before it emits a frame. This is sound because the bao codec verifies chunk groups independently of frame boundaries and the meter counts bytes, not frames.
- Concurrent streams on a lane share one hash chain and one signing task. Credit does not carry from one stream to another, so a stream that ends strands its unused credit, and each stream carries the current `chain_root` voucher before its first preimage of an epoch: one extra signed message per stream per rollover.
- The varint length prefix adds 1-5 bytes per message: negligible on `ChunkData`, a few percent on a small control frame.
