# ADR 012: Client Architecture, Bootstrap, and Trust Model

**Date:** 2026-04-03
**Status:** Draft

## Context

A client pays for content, holds the Ethereum key that authorizes its payments, and tracks the participating nodes from the on-chain registry. Other ADRs refer to the client, but no other ADR defines it as one entity. This ADR defines the client's bootstrap, its keys, its per-connection identity, and what it verifies and what it trusts.

## Decision

### Scope

The **reference client** runs on a desktop or a server: a POSIX or Windows host with filesystem access, a long-lived process, and the ability to run a QUIC stack and an Ethereum wallet (EOA or Safe). It needs:

- A writable client data directory for keys, the peer store, and download state.
- Direct UDP socket access for iroh QUIC and iroh-relay traversal.
- An encrypted keystore file for the Ethereum key.

**An application that embeds the client SDK is in scope, on a desktop, a server or a phone (iOS, Android).** The application supplies an Ethereum key and a directory for the client state. The key is a hot EOA. Under a capability from a pool owner, the key signs the vouchers ([ADR 003 § PaymentPool](003-payments.md#paymentpool)). Without a capability, the key owns the pool, and the client derives the voucher signer from it ([Ethereum Key](#ethereum-key-secp256k1)).

**Web clients (browser) are out of scope.** A web page cannot open a UDP socket, and the client SDK does not support a relay-only transport.

### Client Roles and Capabilities

A client is a lightweight QUIC endpoint that streams content and pays per MB. It is **not** a registered node and has no on-chain registration requirement. Capabilities:

- Opens `cdn/client/v1` connections to nodes for paid content delivery.
- Picks the node to stream from out of the participating set it already knows (its persisted peer store, or the on-chain registry) and sends a discovery open to each candidate over `cdn/client/v1` ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens), [ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). It issues no `cdn/dht/v1` lookup: a node that lacks the blob resolves holders on the client's behalf through its own pull leg ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)).
- Asks the origins of the content's namespace last, only when no participating node serves the blob ([§ Origin fallback](#origin-fallback)).
- Ranks candidates by measured RTT only ([ADR 037 § Client selection policy](037-regional-proxy-warming.md#client-selection-policy-latency-driven-proxy-preference)). It keeps no reputation score and shares no observations with anyone.
- Maintains a local peer store: registry-fed identity plus a per-peer latency EWMA and a failure-suppression stamp ([ADR 037 § Client RTT map](037-regional-proxy-warming.md#client-rtt-map-and-latency-discovery)).
- Signs vouchers that authorize off-chain USDC payments, from a capability-authorized signer key that the pool owner delegates (by default, a key the client derives for each data dir from the owner key).

### Bootstrap Procedure

Startup sequence from first launch to ready state:

```
1. Load or generate the iroh identity key (see Key Management below)
2. Load the Ethereum key from the encrypted keystore
3. Read the on-chain registry with paginated getParticipatingNodes calls.
     Retry with a bounded budget for the whole read. The whole read stays
     under the user's timeout.
4. If the registry read fails:
     With stored peer identity: fall back to the peer store, and tell the
       user that the identity is cached and how old it is
     With no stored identity: exit with an error
5. Give each peer's registry multiaddrs to iroh as direct-address hints;
     connect directly to a reachable peer, with an iroh relay only as the
     NAT-traversal fallback
6. Build the node list from the registry results, or from the store's
     identity records on fallback
7. Upsert the identity of every returned row into the peer store, under the
     row's operator address. An empty read does not touch the store.
```

The peer store holds one record per operator address in the client data directory.

The on-chain registry is the sole source of the node list. Nodes and clients both build their node list from it. A client reads the origins of a namespace apart from this list, and only for the [origin fallback](#origin-fallback). The peer store's identity half, the last registry snapshot, covers a transient RPC outage. That snapshot includes each peer's last-seen `multiaddrs`, so an outage-fallback dial reaches a reachable peer directly ([ADR 001 § Node Discovery](001-network.md#node-discovery-registry)). A stale cached address loses the iroh path race but never fails a dial. The store's stats half (path RTT from discovery opens, and quoted price from stream responses) lets a client route a fetch without a discovery round when it holds enough fresh candidates. The two halves age on independent clocks: identity refreshes on each registry read, and stats age against the RTT map's staleness TTL ([ADR 037 § Client RTT map and latency discovery](037-regional-proxy-warming.md#client-rtt-map-and-latency-discovery)).

Node-side registry interaction and bootstrap is in [ADR 019 § Step 3.2](019-node-onboarding.md#step-32--build-initial-node-view-from-on-chain-registry).

### Origin fallback

An origin need not participate ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)), so the node list does not name it. When no participating node serves a blob, the client asks the origins of the request's namespace directly. The client asks cache holders first, then the participating nodes that can pull the blob through, then the origins.

**When the client asks.** The client asks the origins when all of these conditions are true:

- The request names a namespace. `namespaceId == 0` has no origins.
- The user pinned no node.
- The client has an `OriginAssignment` address. A gateway takes it from the same client config.
- No lane runs or builds, and no known source can start. A standby counts as a source here ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)).
- No discovery open can still bring an answer.
- A fresh discovery round ended and did not change that.
- No node waits for a later pass on another payment pool ([ADR 005 § Payment pool routing](005-protocol.md#payment-pool-routing)).

The reason that a source cannot start does not matter. It refused, it did not answer, its answer did not verify, it stalled, or the pool's funding does not satisfy it. The client cannot verify why a node refused, so no refusal blocks the fallback. A node that lies about its reason gains nothing. The client asks the origins before a [funding recovery](003-payments.md#funding-recovery) step, because that step can send a transaction on the word of the nodes. There is one exception: in a pass that another pass follows, the step can come first, because the client asks the origins only in the last pass. A source that waits only for the client itself, for example for a lane build to retry, can still start.

The client asks a random sample of the participating set in each round, not the whole set ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). One willing node is enough to pull a blob through, and a read of every node grows with the network. A client that finds no participating node at all reports that, and a download of the SDK then does not ask the origins.

**How the client asks.** The client reads `OriginAssignment.getOrigins(namespaceId)`, then the `OperatorRegistry` rows of those operators in one `getNodesByAddress` call. It drops an operator that is not registered. It does not read participation. It sends each origin a discovery open. The quote ceiling, the signature check, the size proof, the BLAKE3 checks and the vouchers are the same as for any node ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). The client keeps the origins of a namespace in memory for 5 minutes, and never on disk. A read that fails is not an answer: the client asks the origins again after its next discovery round. Fetches that ask together share one failed read.

**Payment pools.** An origin takes the current pass when it accepts the pool of that pass. If it does not, the client pays it in a pass on the first pool of its route that the origin accepts. When that pool already had its pass, the pass runs again. Each pool runs again at most once in a fetch.

**An origin stays last.** An origin starts only while no node, standbys included, can take the work. A node that gave its work away below the client's speed target does not count while another source has the work ([ADR 039 § Slow sources](039-multi-source-parallel-fetch.md#slow-sources)). When an ordinary node can serve again, the origin finishes the range it holds and takes no other range while a node works. A fetch that runs one stream at a time keeps the stream it has, so the origin then finishes its stream first. A standby does not start beside the running lane of an origin. When one origin holds the blob, the client leaves out the origins that answer without it. The client adds no record of an origin round to its peer store, so the round puts no origin in a later selection.

**Takedowns.** The client checks no blacklist. An honest origin follows `ContentBlacklist` and refuses a listed hash itself ([ADR 011 § Enforcement](011-content-takedown.md#enforcement)). A suspended namespace has no origins to ask, because `getOrigins` returns none.

**Errors.** When the origins do not serve either, the final error says how many were asked and counts their answers. When the client could not read the origins, the error gives the cause. When the client has no `OriginAssignment` address, the error says that they were not asked. An answer of an origin that does not verify is a fault of that origin, so the fetch goes on. A gateway answers 404 only when no asked node holds the blob and no origin has it or will serve it. Otherwise it answers 502. The address is an optional setting of the client.

The order is a policy of the client software, not a limit on origins. A client that pins an origin pays it directly, and participation does not gate payment ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)).

### Key Management

Clients manage two independent cryptographic keys. Both live in the client data directory.

#### iroh Identity Key (Ed25519)

- **Purpose:** Defines the client's `NodeId` in the peer mesh. It authenticates QUIC connections on `cdn/client/v1`.
- **Generation:** The client makes it at first startup.
- **Storage:** An owner-only file in the client data directory.
- **Rotation:** Make a new key and reconnect. The old NodeId becomes unreachable. Open payment pools are unaffected, because they are keyed by Ethereum address, not NodeId.

#### Ethereum Key (secp256k1)

- **Purpose:** Signs vouchers (EIP-712) and ephemeral `BindNodeId` messages, or derives the key that signs them. Opens and closes payment pools and signs capabilities that delegate signers. Only operators hold a TOKEN deposit (in `OperatorRegistry`); a client holds none.
- **Two roles:** the pool `owner` funds the deposit and signs capabilities; a **signer** signs vouchers.
- **Lane key per data dir:** by default, a client signs vouchers with a key it derives from the owner key and a random salt. The salt is in the data dir's buyer-pool store. The client does not store the derived key. It calculates the key again from the unlocked owner key on each run. The owner key signs a capability for the derived key on each connection. This capability has no cap below the deposit and no expiry. So two data dirs on one wallet share one pool, but each signs on its own `(pool, signer, provider)` lanes. A data dir does not track the lanes of the other signers on the pool. Before it decides to top up, it reads the pool's deposit and `totalRedeemed` from chain and counts at least `totalRedeemed` as spent.
- **Cold owner, hot signer:** the owner key can stay cold and hold the deposit while it issues a capped, expiring capability to a hot signer key ([ADR 003 § Capability delegation](003-payments.md#capability-delegation)). The owner can delegate many signers, cap each, and retire any by letting its `expiry` lapse.
- **Generation:** The client software does not generate it. The user imports it from an existing wallet.
- **Storage:** An encrypted keystore file (Web3 Secret Storage format, EOA). A Safe or other smart account can own a pool and issue a capability to an EOA signer. A smart account cannot be a voucher `signer`, because nodes verify bindings and vouchers by recovery only ([ADR 024 § Off-Chain Signature Verification — EOA Recovery Only](024-account-abstraction.md#off-chain-signature-verification--eoa-recovery-only)).

**Voucher signing needs a hot key.** A hardware wallet needs a physical confirmation for each signature, and delivery signs vouchers during the stream ([ADR 003 § Hash-chain metering (PayWord)](003-payments.md#hash-chain-metering-payword)). The capability-authorized signer of [ADR 003 § PaymentPool](003-payments.md#paymentpool) answers this: a hot EOA signer is limited to one pool, bounded by its `spending_cap` and retired by its `expiry`.

#### Key Summary

| Key | Algorithm | Custody split | Rotation |
| --- | --- | --- | --- |
| iroh identity | Ed25519 | None | New key + reconnect |
| Ethereum | secp256k1 | Optional: cold owner (EOA or Safe) delegates a hot EOA voucher signer ([ADR 003 § PaymentPool](003-payments.md#paymentpool)) | Wallet-level; signer retired by capability `expiry` |

### Identity Lifecycle

Client identity bindings are **ephemeral and per-connection**, per [ADR 003 § Off-Chain Ephemeral Binding](003-payments.md#off-chain-ephemeral-binding-for-clients) and [ADR 005 § Client identity binding](005-protocol.md#client-identity-binding).

**Lifecycle:**

1. **Startup:** Load the iroh key (the `NodeId`) and the Ethereum key.
2. **Connect:** Open a QUIC connection to a node on `cdn/client/v1`.
3. **Bind:** The first `StreamRequest` on the connection includes `ethereum_address` and `binding_signature`, an EIP-712 `BindNodeId(nodeId)` signature.
4. **Session:** The node recovers the signer from the 65-byte signature and compares it with the claimed address. It rejects a smart-account binding ([ADR 024 § Off-Chain Signature Verification — EOA Recovery Only](024-account-abstraction.md#off-chain-signature-verification--eoa-recovery-only)). It caches the verified address for the connection's lifetime. The address a voucher must recover to is the capability-authorized signer, not the binding. Later requests on the same connection omit these fields.
5. **Disconnect:** The node discards the cached binding. No on-chain state remains.

**Why the binding needs no nonce:** the node uses a binding only on the authenticated QUIC connection where it arrived, whose remote id is the signed `nodeId`. A replayed binding names a `NodeId` that only its key holder can authenticate as. No contract accepts a `BindNodeId` signature.

**Key rotation:** A new iroh key gives a new NodeId. The client signs a fresh `BindNodeId` with the same Ethereum key and the new NodeId. Open pools and their lanes remain valid. A pool is keyed by `(owner, poolNonce)`, and a lane by `(pool_id, signer, provider)`. None of these is a NodeId.

**Key compromise response:**

| Compromised key | Impact | Response |
| --- | --- | --- |
| iroh Ed25519 | Attacker can impersonate the client NodeId but cannot sign vouchers or move funds. | Make a new iroh key and reconnect. |
| Ethereum secp256k1 (voucher signer) | Attacker can sign vouchers up to this signer's remaining `spending_cap`. A data dir's default lane key has no cap and no expiry, so its exposure is every pool that authorized it, up to the full deposit. | Let the capability `expiry` lapse ([ADR 003 § Revocation](003-payments.md#revocation)). For a default lane key, close and reclaim those pools, then reset the data dir's buyer-pool store so that it draws a new salt. |
| Ethereum secp256k1 (owner) | Attacker can move the owner's balance, open pools in its name, sign capabilities, and derive the lane key of every data dir, because the salt is not secret. | Close and reclaim every pool from the owner key and move to a new owner address. |
| Both | Full impersonation | Close and reclaim all pools at once. Make a new iroh key. Use a new Ethereum address. |

### Trust Boundary

#### Verified (trustless): the client checks these cryptographically

- **Content integrity:** BLAKE3 hash verification on every received blob. A malicious node cannot serve corrupted data.
- **Voucher binding:** a capability-authorized signer key produces the EIP-712 voucher signatures. The owner sets how much it authorizes (the `spending_cap`), who may sign, and until when (`expiry`).
- **Rate commitment:** `StreamResponse` carries an `operator_sig` over the response fields, which binds the node's registered Ethereum identity to the quoted `rate_per_mb`. The client signs that rate into each voucher, and the node refuses a voucher at another price ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)).
- **Node identity:** the QUIC handshake authenticates the remote NodeId (Ed25519).
- **Payment pool state:** on-chain and publicly verifiable. The owner can always close and reclaim; a node can always redeem its lanes.

#### Trusted: the client relies on external guarantees

- **RPC endpoints:** the governance-chain RPC returns correct registry data. A compromised RPC can return a fabricated node list.
- **Registry correctness:** the `OperatorRegistry` contract reflects registered and participating operators. EVM execution enforces this.

#### Not trusted: the client does not rely on these

- A node's self-reported metadata (region) beyond what is signed. The region claim only shortlists which registry candidates the client opens; it is never a rank key. The failover order is measured RTT, which a node cannot forge ([ADR 037 § Client selection policy](037-regional-proxy-warming.md#client-selection-policy-latency-driven-proxy-preference)).
- Reputation reported by other peers. The client ranks nodes solely from its own measured RTT and failure history.
- Node availability promises beyond signed stream responses.

### Client Configuration

A client and a node share one config schema. A client reads the governance chain for the registry and pays on a payment chain ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)). It picks a `PaymentPool` contract for each node by the rules of [ADR 005 § Payment pool routing](005-protocol.md#payment-pool-routing). A delegated client pays only through the contract of its capability's pool. An optional `[client] region_allowlist` restricts discovery opens to nodes whose region matches.

## Consequences

### Positive

- One ADR defines client behavior.
- An explicit trust boundary makes security assumptions auditable.
- Key management is simple (a file-based EOA keystore). A high-value client splits custody by delegating a hot EOA voucher signer from a cold owner, with no account-abstraction machinery ([ADR 003 § PaymentPool](003-payments.md#paymentpool), [ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support)).

### Negative

- A file-based keystore is weaker than a hardware wallet.
- A hardware wallet cannot sign vouchers at delivery speed. The hot signer is a software EOA, delegated from a cold owner for custody ([ADR 003 § PaymentPool](003-payments.md#paymentpool)).

## Multi-Source Download

[ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1) specifies how a client fetches byte ranges of one blob from several nodes in parallel. Every fetch runs one acquire loop.

## Download Resume

An interrupted download resumes from the verified bytes that the client kept: it continues the fetch from the last BLAKE3-verified offset via `StreamRequest{byte_offset}`. If the client's pool is still open on-chain, the client reuses it.
