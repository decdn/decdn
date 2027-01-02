# Architecture Overview

**Date:** 2026-03-28
**Status:** Living document, updated as ADRs are added or revised

## What This Is

A decentralized CDN with two participant roles:

- **Nodes** (providers) cache and serve content and compete on price and latency. An operator holds a TOKEN deposit in `OperatorRegistry` that pays a per-epoch capacity burn. An operator whose deposit pays an epoch participates in it, and participation gates DHT admission and vote weight ([ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)). Some nodes are configured with an origin backend (S3, NFS, local disk) making them the canonical source for specific content. The **cache role** is permissionless: any operator may pull cached blobs from authorized origins and re-serve them. The **origin role** is DAO-governed: a vetter that governance appoints approves a publisher wallet once, by a signed approval the publisher submits, and the vetted publisher then seats its own operators per namespace. An origin registers with no deposit, and participation is optional for it ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)). Namespace 0 (content published without a namespace) has no authorized origins. No external origin URL is ever exposed.

- **Clients** consume content. They pay nodes per MB via off-chain vouchers backed by a shared payment pool on a payment chain. The protocol has two tiers: the governance chain (Ethereum L1) and any number of payment chains ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).

## System Diagram

```mermaid
graph TD
    subgraph Nodes
        N1["Node (cached)"]
        N2["Node (origin-backed)"]
        N3["Node (cached)"]
    end

    subgraph Clients
        C1[Client]
        C2[Client]
        C3[Client]
    end

    subgraph "Provider Infrastructure (external)"
        S3[("Hidden Origin Backend<br/>S3 / R2 / B2")]
    end

    N1 <-->|"cdn/client/v1<br/>paid per-MB"| N2
    N2 <-->|"cdn/client/v1<br/>paid per-MB"| N3
    N1 <-->|"cdn/client/v1<br/>paid per-MB"| N3

    C1 -->|"cdn/client/v1<br/>paid per-MB"| N1
    C2 -->|"cdn/client/v1<br/>paid per-MB"| N2
    C3 -->|"cdn/client/v1<br/>paid per-MB"| N3

    N2 -.->|opaque fetch| S3
```

Clients send discovery opens (`cdn/client/v1` streams with no voucher) to candidate nodes from the on-chain registry (or skip them with a fresh persisted peer store), decide each answer as it arrives ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)), stream from the first node that serves over that same `cdn/client/v1` stream, and pay via off-chain payment vouchers (denominated in the payment token). When no participating node serves, a client asks the origins of the content's namespace last ([ADR 012 § Origin fallback](012-client.md#origin-fallback)). On a cache miss, a node performs a DHT FIND_VALUE lookup (`cdn/dht/v1`), sends the returned candidates discovery opens, pays the first that serves, and pulls via `cdn/client/v1` (paid). When DHT returns no providers, or the holders that answer do not cover every block of the blob, the on-chain origin directory ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)) is the deterministic last-resort fallback. Every byte delivered, client to node or node to node, is paid.

## Reading Order

For readers approaching the protocol top-to-bottom, follow this thematic order rather than the numeric one. Each chapter assumes the previous chapters are read. (See also [`README.md` § Design principles](README.md#design-principles) for the protocol's framing before diving in.)

> **Maintenance note:** the reading-order book lists these files in `BOOK_SRCS` of [`adr/Makefile`](Makefile). When you change a chapter below, update that list and run `make check-book-list`.

### Chapter 1: Foundations

The implementation language, the peer mesh, content addressing, and the wire protocol that carries paid delivery.

1. [ADR 000: Language and Core Networking Stack](000-language.md#adr-000-language-and-core-networking-stack)
2. [ADR 001: Network Topology and Peer Mesh](001-network.md#adr-001-network-topology-and-peer-mesh)
3. [ADR 002: Content Addressing](002-content-addressing.md#adr-002-content-addressing)
4. [ADR 005: Wire Protocol](005-protocol.md#adr-005-wire-protocol)
5. [ADR 038: Bao Verified-Range Streaming on cdn/client/v1](038-bao-verified-range-streaming.md#adr-038-bao-verified-range-streaming-on-cdnclientv1)

### Chapter 2: Discovery

How a requester finds the right peer for a given hash.

1. [ADR 022: Content Discovery at Scale (DHT)](022-content-discovery.md#adr-022--content-discovery-at-scale)
2. [ADR 037: Latency-Driven Proxy Warming for Regional Locality](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)
3. [ADR 039: Multi-Source Parallel Fetch Scheduling on cdn/client/v1](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1)

### Chapter 3: Payments

Off-chain vouchers backed by a shared payment pool, and the client that signs them.

1. [ADR 003: Payment Model](003-payments.md#adr-003-payment-model)
2. [ADR 012: Client Architecture, Bootstrap, and Trust Model](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)
3. [ADR 024: Account Abstraction and Safe Smart Wallet Support](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support)

### Chapter 4: Tokenomics & incentives

The economic model: supply, the fee split, and TOKEN's one protocol use.

1. [ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics) (canonical umbrella)
2. [ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)

### Chapter 5: Verification & enforcement

How the network responds to misbehavior.

1. [ADR 008: Reputation System](008-reputation.md#adr-008-reputation-system)
2. [ADR 011: Content Takedown and Origin Assignment](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment)

### Chapter 6: Governance & contracts

The governance model that sets the parameters, and the on-chain interaction map.

1. [ADR 009: Governance Model](009-governance.md#adr-009-governance-model)
2. [ADR 036: Capacity Voting Weight](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)
3. [ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model)

### Chapter 7: Operations

Node onboarding, the node-local cache policy, and the buy ceiling.

1. [ADR 019: Node Onboarding and Bootstrapping Flow](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow)
2. [ADR 040: Pluggable Cache Admission and Eviction Policies](040-cache-policy.md#adr-040-pluggable-cache-admission-and-eviction-policies)
3. [ADR 041: Refuse-to-Serve Economics](041-refuse-to-serve.md#adr-041-refuse-to-serve-economics)

### Chapter 8: Supporting infrastructure

The privacy-surface inventory, which applies across the chapters above.

1. [ADR 017: Privacy Analysis](017-privacy.md#adr-017-privacy-analysis)

### Appendices: Reference Patterns

Appendices document patterns, reference implementations, and operational guidance built **on top of** the protocol. They are not part of the core spec, and alternative implementations are acceptable. See [`README.md` § Decision-record context](README.md#decision-record-context).

1. [Directory Bundles](appendix-bundles.md#appendix-directory-bundles): the bundle manifest format and the `decdn:` URI
2. [Observability and Metrics](appendix-observability.md#appendix-observability-and-metrics): metric naming, registry, and alert thresholds
3. [Governance chain and payment chain admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission): the admission test for a payment chain
4. [deCDN Binaries](appendix-binaries.md#appendix-decdn-binaries--decdn-node--decdn-split): the `decdn-node` daemon and `decdn` CLI split, the admin surface, and safe restarts
5. [Public HTTP Gateway](appendix-gateway.md#appendix-public-http-gateway): a paying client reached over HTTP
6. [Pull Receipts](appendix-pull-receipts.md#appendix-pull-receipts): what a pull receipt proves offline

## Architectural Decisions

Numeric per-ADR index.

- **[ADR 000: Language and Core Networking Stack](000-language.md#adr-000-language-and-core-networking-stack)**: Rust and iroh.
- **[ADR 001: Network Topology and Peer Mesh](001-network.md#adr-001-network-topology-and-peer-mesh)**: flat mesh over the on-chain registry.
- **[ADR 002: Content Addressing](002-content-addressing.md#adr-002-content-addressing)**: BLAKE3 blobs, opaque node backends.
- **[ADR 003: Payment Model](003-payments.md#adr-003-payment-model)**: off-chain vouchers on a shared pool.
- **[ADR 005: Wire Protocol](005-protocol.md#adr-005-wire-protocol)**: `cdn/client/v1` and `cdn/dht/v1`.
- **[ADR 008: Reputation System](008-reputation.md#adr-008-reputation-system)**: local per-peer scoring only.
- **[ADR 009: Governance Model](009-governance.md#adr-009-governance-model)**: capacity-weighted Governor with bounded parameters.
- **[ADR 011: Content Takedown and Origin Assignment](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment)**: attestation withdrawal and regional notice lists.
- **[ADR 012: Client Architecture, Bootstrap, and Trust Model](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)**: client bootstrap, keys and trust boundary.
- **[ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model)**: call graph, custody and access control.
- **[ADR 017: Privacy Analysis](017-privacy.md#adr-017-privacy-analysis)**: privacy surface and adversary tiers.
- **[ADR 019: Node Onboarding and Bootstrapping Flow](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow)**: bare server to paid delivery.
- **[ADR 022: Content Discovery at Scale](022-content-discovery.md#adr-022--content-discovery-at-scale)**: Kademlia DHT with origin attestations.
- **[ADR 024: Account Abstraction and Safe Smart Wallet Support](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support)**: smart accounts on-chain, EOA off-chain.
- **[ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics)**: fixed falling supply, 90/10 fee split.
- **[ADR 036: Capacity Voting Weight](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)**: vote weight is burned capacity.
- **[ADR 037: Latency-Driven Proxy Warming for Regional Locality](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)**: nearby non-holder warms the first copy.
- **[ADR 038: Bao Verified-Range Streaming on cdn/client/v1](038-bao-verified-range-streaming.md#adr-038-bao-verified-range-streaming-on-cdnclientv1)**: verified byte ranges over bao.
- **[ADR 039: Multi-Source Parallel Fetch Scheduling on cdn/client/v1](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1)**: one acquire loop across holders.
- **[ADR 040: Pluggable Cache Admission and Eviction Policies](040-cache-policy.md#adr-040-pluggable-cache-admission-and-eviction-policies)**: node-local cache admission and eviction.
- **[ADR 041: Refuse-to-Serve Economics](041-refuse-to-serve.md#adr-041-refuse-to-serve-economics)**: a node never pays more than it charges by default.
- **[ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)**: deposit pays a per-epoch capacity burn.

## Key Invariants

- No external origin URL exists: content enters the network through origin-backed nodes whose backends are hidden
- A node cannot deliver paid content without being reachable via iroh NodeId
- A node cannot earn without delivering verifiable bytes: a BLAKE3 hash mismatch voids payment
- A node enters the DHT only in an epoch its operator participates in: the operator's deposit paid that epoch's burn ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates))
- An operator holds vote weight only while it participates, and the weight is the capacity it pays the burn for ([ADR 036 § Formula](036-capacity-voting-weight.md#formula))
- An origin registers with no deposit, and burns nothing while it does not participate; as an origin, it serves only the namespaces that seat it
- The fee path is immutable: `PaymentPool.sweepRecipient` names `FeeRouter`. Each pool pays `operatorBps` (9000 at launch) to the operator and sweeps the rest as one total. CCTP mints it to `FeeRouter`, and `forward`, which any account can call, pays the whole balance to the fee recipient
- A proposal that changes the fee recipient or who may act on the protocol is sensitive ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals))
- A signed response is attributable without a chain read: the requester pays the address that `operator_sig` recovers to ([ADR 005 § Signer binding](005-protocol.md#signer-binding))
- A NodeId claim needs no key proof. A claimant without the NodeId key gets no traffic, no payment and no DHT record under that NodeId, because the iroh handshake authenticates the key ([ADR 003 § NodeId Claims](003-payments.md#operatorregistry-and-nodeid-claims))
- A payment pool amortizes on-chain costs across every node and signer it backs; per-MB payments are off-chain vouchers, redeemed per node
- Safety bounds on all governable parameters are hardcoded: governance cannot set `k` to zero or move it by more than one step per epoch (see [ADR 009](009-governance.md#adr-009-governance-model))
- An honest node serves a hash only under a live origin attestation, so a publisher's withdrawal reaches it within the attestation TTL (see [ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation))
- An honest node refuses every hash whose tag is on a regional notice list it follows (see [ADR 011 § Enforcement](011-content-takedown.md#enforcement))

## Threat Model

This is the coverage map for adversarial behavior. Each ADR reasons about the attacks against its own subsystem; this table names every adversary class and points to the one section that owns the defense. Add the attack here when you write it, and link to that home instead of re-deriving the argument.

Two things shape how a defense reads in its home ADR. First: most defenses are **node-local policy**, not protocol rules. A node bounds its own exposure because doing so is its rational optimum. The ADR's job is to prove that local self-interest is sufficient, not to pin the knob. Protocol-enforced defenses (signatures, on-chain checks) are marked below; everything else is node policy and is tunable per operator. Second: the durable content is the **invariant** a defense preserves, not the mechanism that preserves it. The mechanism (credit window, admission cap, rate-bucket size) is local and tunable and lives in code and config; the ADR fixes the property.

**Free-riding or resource-exhausting client**: wants bytes without paying, or wants to burn node resources.

| Attack | Bounded by | Home |
|---|---|---|
| Voucher withholding | Self-enforcing per-stream credit: the node sends a frame only against payment already on the stream, so its unpaid exposure is zero; a payer's pay-ahead is capped by its own window | [ADR 003 § Voucher withholding](003-payments.md#voucher-withholding) |
| Pool oversubscription | Contract pays `min(desired, capRoom, remaining)` (protocol); refundable floor `M` for pool balance (node policy) | [ADR 003 § Pool oversubscription](003-payments.md#pool-oversubscription-one-deposit-backs-many-nodes) |
| Owner reclaims before a node redeems | Grace window + periodic redeem sweep capped well inside it (protocol + node policy) | [ADR 003 § Owner reclaims before a node redeems](003-payments.md#owner-reclaims-before-a-node-redeems) |
| Discovery-open load / resource exhaustion | Per-peer token bucket; no miss path for a participating operator; no chain read before the first voucher, no pin or fill before the first credit, a first-voucher deadline and a short idle close for a connection with no voucher (node policy) | [ADR 003 § Discovery-open load](003-payments.md#discovery-open-load) |
| Handshake flood from forged addresses | Deadline on each handshake, cap on open handshakes from unproven addresses, then a stateless QUIC `Retry` (node policy) | [ADR 005 § Connection lifetime](005-protocol.md#connection-lifetime) |
| Unpaid request flood (signatures, origin `.meta` header reads, chain reads) | Per-peer token bucket before the request is read; two presence-read budgets for each remote origin root, one for unseen hashes and one for known hashes; batched admission chain reads; signer reads only for a requester with a lane or a verified capability (node policy) | [ADR 005 § Request rate limiting](005-protocol.md#request-rate-limiting) |

**Malicious serving node**: wants payment without honest service, or to cheat pricing, region, or takedown.

| Attack | Bounded by | Home |
|---|---|---|
| Data withholding | Self-enforcing; client never pays past acknowledged bytes, resumes elsewhere | [ADR 003 § Data withholding](003-payments.md#data-withholding) |
| Corrupted delivery | Progressive BLAKE3 verification voids payment for a corrupt window (protocol) | [ADR 003 § Corrupted delivery](003-payments.md#corrupted-delivery) |
| Rate bait-and-switch | Self-enforced: the client sees the signed quote before it pays and signs the price into each voucher (protocol) | [ADR 003 § Rate bait-and-switch](003-payments.md#rate-bait-and-switch) |
| Content withholding (advertise, refuse to serve) | Reputation penalty only; publishers seat redundant operators | [ADR 003 § Content withholding](003-payments.md#content-withholding) |
| Serving a hash on its region's notice list | Honest nodes refuse it; the operator answers to its region's law (off-protocol) | [ADR 011 § Why one-way tags](011-content-takedown.md#why-one-way-tags) |
| Region mis-attestation | Self-attestation is canonical; ranking uses measured RTT, so a false region gains no rank | [ADR 001 § Node Region Metadata](001-network.md#node-region-metadata) |
| Third-party forced close / redeeming another's lane | Access control: `closePool` is owner-only, redemption binds `msg.sender` (protocol) | [ADR 003 § Third-party forced close (DoS)](003-payments.md#third-party-forced-close-dos) |

**Network / peer-layer adversary**: wants to poison discovery, isolate a client, or flood the mesh.

| Attack | Bounded by | Home |
|---|---|---|
| Eclipse | On-chain contracts as the sole discovery source (the registry, and `OriginAssignment` for the origins), with a persisted peer store as the outage fallback | [ADR 012 § Bootstrap Procedure](012-client.md#bootstrap-procedure) |
| DHT poisoning / flooding | Holder bound to its QUIC NodeId + origin attestation on every record + DHT rate limiting + a routing table of participating operators only (protocol + node policy) | [ADR 022 § DHT Rate Limiting](022-content-discovery.md#dht-rate-limiting), [§ Routing Table](022-content-discovery.md#routing-table), [§ Origin Attestation](022-content-discovery.md#origin-attestation) |
| Voucher replay | Cumulative watermark pays `0` on a re-submitted voucher (protocol) | [ADR 003 § Replay attack on vouchers](003-payments.md#replay-attack-on-vouchers) |

**Sybil / economic adversary**: wants cheap identities to dominate selection, pricing, or voting weight.

| Attack | Bounded by | Home |
|---|---|---|
| Sybil nodes | Per-epoch burn of at least the floor per identity + selection score + reputation lag | [ADR 003 § Sybil nodes](003-payments.md#sybil-nodes), [ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor) |
| Rate-fixing cartel | Origin-backed nodes cap price; permissionless cache-only entry disciplines it | [ADR 003 § Rate-fixing cartel](003-payments.md#rate-fixing-cartel) |
| Buying vote weight | Weight costs the capacity burn every epoch; the share cap and `age_ramp` bound how fast influence grows (protocol) | [ADR 036 § Threat Model](036-capacity-voting-weight.md#threat-model) |

**Governance adversary**: wants to capture parameters.

| Attack | Bounded by | Home |
|---|---|---|
| Governance capture | Hardcoded safety bounds on every governable parameter; a higher quorum and majority for the fee recipient and role changes (protocol); 30-day notice of a sensitive proposal, which the canceller multisig enforces | [ADR 009 § Governable Parameters with Safety Bounds](009-governance.md#governable-parameters-with-safety-bounds), [§ Sensitive proposals](009-governance.md#sensitive-proposals) |

**Privacy adversary**: wants to deanonymize clients or nodes, or link their activity.

| Attack | Bounded by | Home |
|---|---|---|
| Traffic analysis, endpoint linkage (tiered T1–T4) | Adversary-tier analysis + prioritized mitigations | [ADR 017 § Disposition Summary](017-privacy.md#disposition-summary) |

Attacks the protocol does **not** defend against, where it relies on an outside assumption instead, are listed under Trust Assumptions below.

## Trust Assumptions

The system relies on several infrastructure-level assumptions beyond the cryptographic guarantees verified on-chain or in-protocol. [ADR 012 § Trust Boundary](012-client.md#trust-boundary) documents the client-specific trust boundary; this section covers system-wide assumptions that span multiple components.

- **RPC provider honesty, per chain.** Nodes and clients trust their governance-chain RPC provider for registry queries and notice-list polling, and their payment-chain RPC provider for pool reads. A malicious payment-chain RPC provider could censor a node's redemption transactions so it misses the grace window and forfeits outstanding vouchers (the force-inclusion path covers this, see [ADR 003 § L2 sequencer censorship](003-payments.md#l2-sequencer-censorship)), or return a fabricated node list to eclipse a client. Mitigation: multiple independent RPC providers.

- **Encrypted transport integrity for voucher confidentiality.** Vouchers are bearer instruments: a leaked voucher is valid regardless of how it was obtained. The system assumes vouchers only traverse encrypted authenticated channels between the relevant parties: client↔node and node↔node cache-miss pulls. Mitigation: QUIC/TLS provides in-transit encryption on all these links; vouchers are never logged or persisted in plaintext. Endpoint compromise or debug output leaking vouchers remains an operational risk.

- **Censorship window, per payment chain.** The redemption grace window assumes that a node's `redeem` reaches the chain within that chain's censorship window ([ADR 003 § L2 sequencer censorship](003-payments.md#l2-sequencer-censorship)). If a sequencer or a group of validators censors it beyond this window, the owner could reclaim before the node is paid. Mitigation: each pool's `disputeWindow` is larger than its chain's censorship window, so a payment chain whose window exceeds the grace window is not admitted ([appendix](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission)).

- **Payment-token behavior stability.** The payment token is native USDC, fixed per pool deployment as an immutable constructor argument. USDC is a standard ERC-20 (no fee-on-transfer, rebase, or transfer hooks). A Circle-side change to USDC semantics or an address/contract freeze is outside protocol control and is the accepted counterparty risk noted in [ADR 003](003-payments.md#adr-003-payment-model).

- **secp256k1 holds.** Pools, vouchers, operator signatures and the chain accounts behind them all rest on secp256k1. A quantum computer that breaks it lets an attacker drain pools and take over operators. deCDN has no defence of its own. It relies on the payment chain and the governance chain to move their accounts to a post-quantum scheme, and on a new `PaymentPool` that owners move to before the attack is practical ([ADR 003 § Quantum-capable attacker](003-payments.md#quantum-capable-attacker)).

- **iroh relay availability.** iroh relays broker NAT traversal and relay end-to-end encrypted traffic when a direct connection fails. They cannot inspect, cache, or modify content, and the protocol pays them nothing; deployments self-host relays as operational infrastructure.

## Origin Backends

Origin-backed nodes hold the canonical bytes and are pulled only on cache miss; whether an operator is *recognized* as origin is governed on-chain via `OriginAssignment`, where a vetter that governance appoints approves the publisher wallet and the vetted publisher seats its own operators (see [ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority) and [ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces)). Configuring an origin backend locally without DAO authorization simply means the operator's bytes are served as cache. Supported backends (any S3-compatible object store, an NFS mount, or local disk) and how a node maps a hash to its stored object are purely operational: the protocol only requires that a node deliver the correct bytes for a given hash.

## Sealed Content

A publisher can seal content before it publishes it. A sealed blob is an ordinary blob whose hash is the BLAKE3 hash of the ciphertext, so nodes cache, serve, verify and charge for it like any other blob. The network does not enforce access control: the holder of the keys does. A master key derives one key for each epoch (a fixed run of chunks) of each object, and a key server hands an epoch key only to a participant it entitles. Content has three classes: public, private (one epoch), and licensed (many epochs and a key server). Epoch keys are symmetric, so a reader trusts the bytes through the hash it gets from the publisher. A holder keeps every epoch key it gets, so the epoch is the smallest part of an object that a publisher can withhold. An operator without the keys sees the hash, the size, the request timing and who asks, but not the bytes. Takedown acts on the hash, so it applies to sealed blobs too ([ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment)).

## Observability

The daemon serves an OpenMetrics `/metrics` endpoint and a loopback admin surface ([Binaries § Admin surface](appendix-binaries.md#admin-surface)). ADRs and this overview refer to metrics by informal short names (for example `streams_active`, `vouchers_received`, `channels_open`). [Observability and Metrics](appendix-observability.md#appendix-observability-and-metrics) maps each to its exported `decdn_`-prefixed series and pins the naming convention and alert thresholds.

## Non-Goals

- **DRM / content protection**: blobs are served public-by-default; confidentiality is an app-layer concern. A publisher seals content with keys it holds; see [Sealed Content](#sealed-content).
- **Transcoding / adaptive formats**: content-addressed bytes are delivered verbatim; transforming them would break the hash.
- **Search, discovery, recommendation**: an external, additive layer, not the core protocol.
- **Web clients**: the reference client is a native binary, and an application can embed the client SDK. A web page cannot open a UDP socket ([ADR 012 § Scope](012-client.md#scope)).
- **Erasure coding**: blobs are fully replicated across nodes, not erasure-coded.
