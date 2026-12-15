# ADR 038: Bao Verified-Range Streaming on `cdn/client/v1`

**Date:** 2026-06-15
**Status:** Accepted

## Context

A receiver verifies every byte it gets against the content hash ([ADR 002](002-content-addressing.md#adr-002-content-addressing)). Two needs set how it does this:

- **Verified resume.** A failover requester resumes from the last verified byte ([ADR 005 § Seek and resume](005-protocol.md#seek-and-resume)). A request at `byte_offset > 0` has no earlier bytes, so the receiver must verify the range on its own.
- **Parallel multi-source fetch.** Disjoint ranges from different nodes must each verify against the content address, so that one lying source is rejected at its own range ([ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1)).

A flat, sequential digest cannot do either: it commits only to the whole blob, and byte `N` needs bytes `0..N`. BLAKE3 is a Merkle tree. The content hash **is** the root of a binary tree over the chunks of the blob. With the interior nodes (the **outboard**), any range verifies against the root with an `O(log n)` proof and no earlier bytes. This is the bao verified-streaming format.

The outboard is content-derived and self-validating. BLAKE3 is canonical, so every holder derives the same tree, and the receiver checks every proof against the root it asked for. No party is trusted, and nothing is sent as authoritative. A node's blob store builds and keeps the outboard when it imports a blob, so the serve path reads it and does not compute it again. An origin backend publishes the same tree in the `.meta` object of the blob ([ADR 037 § Origin-tier pull-through](037-regional-proxy-warming.md#origin-tier-pull-through-ranged-fetch--external-outboard)). That gives a node proof nodes for a blob it does not hold. The publish path computes only the flat root and needs no blob store. The flat root is the bao root by construction, so the first node that imports the bytes derives a matching outboard.

## Decision

The `cdn/client/v1` payload carries bao's native **interleaved verified-stream encoding**: proof nodes appear inline, immediately before the data they authenticate, in tree order. The receiver feeds the stream into a bao verifying decoder. The decoder validates each chunk group against the root content hash **as it arrives, at any byte offset**, and rejects on the first mismatch.

### Verification model

The content hash roots a BLAKE3 Merkle tree over chunk groups of 16 KiB. To deliver a range, the serving node interleaves chunk-group data with the sibling and spine hashes that connect those groups to the root. The receiver:

- Verifies each group against the root **incrementally**, and rejects corruption at the offending group, not at stream end.
- Verifies at chunk-group granularity. A resumed fetch restarts at the next unverified 16 KiB group boundary, never in the middle of a group.

Proof overhead is `O(log n)`: on the order of a kilobyte of sibling hashes for a multi-gigabyte blob, paid at range boundaries, not per chunk.

### Wire format

`ChunkData` payloads carry bao verified-stream bytes (interleaved data and proof nodes). The `StreamResponse`, `Voucher`, `ChunkPreimage` and `StreamEnd` messages carry no bao bytes. Payment messages interleave with the data: the sender frames the bao stream into sender-sized pieces, each no larger than one `CHUNK_BYTES` payment interval, and the receiver joins them before it feeds the decoder. The codec is the sole verifier, so frame boundaries are independent of chunk-group boundaries. The codec handles the partial final group and the right-edge spine.

### Serve side

A serving node emits the bao encoding for the requested chunk-group range from one of two proof sources. The client-facing payload is **always** bao-encoded. There is no raw-byte path on the wire. Both sources produce the same wire bytes, so the client cannot tell them apart.

- **Persisted outboard.** For a blob the node holds, the node reads the outboard from its store and exports the requested range. The export validates each emitted proof node and chunk group against the root `H`. Held bytes or an outboard can change on disk after admission. The serve then stops at the first group that does not match, and the node quarantines the hash ([ADR 040 § Pinning, durable operator-evict, and the open-stream pin stay engine-enforced](040-cache-policy.md#pinning-durable-operator-evict-and-the-open-stream-pin-stay-engine-enforced)).
- **Streamed local-outboard pull.** A node that does not hold the blob serves a request of any shape from an origin backend that publishes a `.meta` object for the blob. It fetches the outboard from that object and drives a streaming bao encoder over the origin's bytes as they arrive. It forwards the encoded wire to the paying client and writes the same bytes into its store at the same time, so the serve starts before the blob lands locally. The fetched outboard is **untrusted**: the encoder verifies every chunk group against `H` while it streams. A mismatch aborts the stream, and the node never commits the partial bytes as a local copy. [ADR 037 § Origin-tier miss](037-regional-proxy-warming.md#origin-tier-miss-stream-while-store) gives the window pacing and voucher gating that this path shares with the node-to-node path.

The **origin acquisition hop is internal, not `cdn/client/v1`**, so the client cannot see which source a node uses. The origin route serves only under a size that the size proof in the origin's `.meta` header proves. A node does not serve a blob from an origin that publishes no `.meta` for it, and a missing or broken origin object is an origin fault. Every request shape takes the streamed route: a whole blob, a bounded range or a resumed tail. The pull leg draws only the missing chunk groups of the span ([ADR 037 § Origin-tier pull-through](037-regional-proxy-warming.md#origin-tier-pull-through-ranged-fetch--external-outboard)). On a **node-to-node** cache-miss pull, the upstream holder serves bao, and the serving node verifies and forwards it as it writes its own store ([ADR 037 § Node serving](037-regional-proxy-warming.md#node-serving-window-paced-pull-through)).

### Receive side

The receiver feeds the stream to a bao verifying decoder as it arrives. A corrupt chunk group aborts the pull at that group. A range that begins at `byte_offset > 0` verifies on its own against the root. There is no whole-blob fallback for resumed requests.

### Size proof

A size proof states and proves the size of a blob before any range of it arrives. It is the only way a message states a blob size ([ADR 005 § Bounded byte ranges](005-protocol.md#bounded-byte-ranges)). It holds the size and the bao encoding of the final BLAKE3 chunk at block size 0: one pair of parent hashes (64 bytes) for each level on the path from the root to the last chunk, top down, then the last chunk (at most 1 KiB). The stock bao decoder verifies the encoding against the root and the size. BLAKE3 binds the length of the input into the tree, so a proof verifies for the true size and for no other. The longest encoding is 1 KiB and 54 pairs (4,480 bytes), the depth of the tree for the largest `u64` length. The wire bounds the encoding at that length at decode. A proof for a blob of 100 GiB is under 3 KiB.

A size proof depends on the hash alone. It names no node and carries no signature, so any party that holds one can pass it on. The group-level outboard stores no hash below a 16 KiB chunk group, so an encoder computes the pairs inside the last chunk group from the bytes of that group. A node that holds the last chunk group builds the proof from it.

**The `.meta` object.** An origin makes the proof when it indexes a blob, in the same pass as the outboard, and writes both into the `.meta` object of the blob: a header that holds the size as 8 little-endian bytes, the proof length and the proof, then the outboard. The header is the origin's statement of the size. A node reads no other origin source for a size. A blob with no `.meta`, or with a header whose proof does not verify, is not served from the origin and is not advertised. The verifier allocates nothing that grows with the stated size.

The proof is not paid for. It carries the last bytes of the blob, at most 1 KiB, and the whole blob when the blob is no longer than one BLAKE3 chunk. It travels once per response.

### Payment metering

Paid bytes are the bytes on the wire: content data **plus** interleaved proof nodes. The proof is real bandwidth that the operator serves, and metering the raw stream keeps payment a single byte count. To exclude proof bytes, payer and node would have to agree on how many proof bytes were interleaved. That is a dispute surface for an overhead of about 0.4% (one 64-byte node per 16 KiB group, about 1/256 of content).

The payer pays ahead of delivery, within its credit window ([ADR 003 § Credit Window](003-payments.md#credit-window)). The decoder checks each parent pair and each leaf before it reads the next item, and the payer stops paying at the first item that does not verify. The payer's loss on a stream that fails verification, or on a stream that it stops, is the credit that the stream holds at that moment, at most one window. The floor of the window is one chunk plus one chunk group, because the leaf that completes a chunk can extend one chunk group past the chunk boundary.

### Scope boundary

This ADR specifies **verification only**: any range is independently checkable against the content address. The **multi-source fetch scheduler** (range splitting across peers, concurrency and reassembly, re-dispatch, voucher accounting across sources) is [ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1). Verified ranges are its safety prerequisite, and they also make a resumed tail verifiable on the single-source path.

Range-keyed discovery, which advertises the coarse blocks of `H` that a node holds on `cdn/dht/v1`, is [ADR 022 § Range-keyed partial-holder discovery](022-content-discovery.md#range-keyed-partial-holder-discovery). This ADR supplies only the per-range verification it relies on.

## Consequences

### Positive

- A request at any `byte_offset` verifies its own range against the content hash, with no trust in the serving node and no need to hold the whole blob later.
- Each range verifies independently against one root, which is the safety precondition for parallel multi-source fetch.
- Early rejection: the receiver catches corruption at the offending chunk group, so it abandons a bad stream sooner.
- No new trusted surface: the outboard is content-derived and self-validating, whether the node reads it from its own store or fetches it from an origin. A held blob costs no hot-path computation, because its store holds the outboard from import.
- The publisher path stays flat-root with no blob store, and the flat root is the bao root by construction.

### Negative

- Every node and client must produce and consume the bao encoding.
- Payment meters proof bytes as well as content (about 0.4% overhead).
- An origin must publish a `.meta` object for each blob. A blob without one is not served from that origin. `decdn origin index` writes it.
- The origin-cold path costs two extra origin reads per cold serve, both of the `.meta` object. The first is the header, which states and proves the size, because the outboard alone does not pin the length of the final chunk group. The second is the outboard, about 0.4% of the blob size. The path also hashes the origin bytes on the serve path, because those bytes arrive unverified.

### Risks

- **Codec coupling.** Verification depends on the bao encoding of the `bao-tree` codec. A format change across dependency upgrades is a wire change. The dependency is pinned, and its encoding is part of the protocol contract.
- **Framing and grouping mismatch.** Payment frames (1 MiB chunks) and bao chunk groups differ in size, and incorrect reassembly before decoding fails verification. The codec is the sole verifier, and tests cover reassembly (resumed range, corrupt tail, whole-blob equivalence).
