# ADR 017: Privacy Analysis

**Date:** 2026-04-04
**Status:** Accepted

## Context

The protocol makes deliberate privacy tradeoffs that favor decentralization and accountability over confidentiality. The decisions sit in [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), [ADR 002](002-content-addressing.md#adr-002-content-addressing), [ADR 003](003-payments.md#adr-003-payment-model), [ADR 005](005-protocol.md#adr-005-wire-protocol), [ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model), [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale) and [architecture.md](architecture.md#architecture-overview). This ADR maps the full privacy surface in one place and gives each exposure an explicit disposition.

**Scope boundary:** This ADR covers protocol-level privacy: data observable through CDN protocol participation and on-chain interactions. Application-level privacy is the application's responsibility.

## Decision

### Adversary Model

Organized by adversary capability. Each tier subsumes the tier below it.

| Tier | Adversary | Capabilities | Real-World Examples |
|------|-----------|-------------|---------------------|
| T1 | Passive network observer | Observes QUIC connection metadata (IP pairs, timing, volume), on-chain transactions and events | ISP, nation-state passive surveillance, blockchain analytics firm |
| T2 | Active protocol participant | All of T1 plus: operates participating nodes or seated origins, sends discovery opens, opens payment pools, observes discovery answers | Competing CDN, curious node operator, researcher |
| T3 | Infrastructure operator | All of T2 plus: operates an RPC endpoint or iroh relay | RPC provider (Alchemy, Infura), relay operator |
| T4 | Compromised endpoint | Has memory or disk access to a specific client or node | Device theft, malware, law enforcement with warrant |

### Privacy Surface Inventory

Each row is a discrete data exposure. The **ID** keys the disposition below.

| ID | Surface | Data Exposed | Min. Tier | Source ADR |
|----|---------|-------------|-----------|------------|
| P-02 | On-chain payment pools | Pool IDs, owner Ethereum address, signer and provider addresses (revealed at redemption), deposit amounts, redemption events | T1 | [003](003-payments.md#adr-003-payment-model) |
| P-03 | On-chain operator registry | `nodeId`, `ethAddress`, `multiaddrs`, `regionHint`, registration timestamps | T1 | [001](001-network.md#node-discovery-registry) |
| P-04 | ALPN protocol identification | QUIC TLS ClientHello reveals which ALPN is negotiated (`cdn/client/v1`, `cdn/dht/v1`). A discovery open and a paid stream share `cdn/client/v1`, so the ALPN does not tell them apart | T1 | [005](005-protocol.md#adr-005-wire-protocol) |
| P-07 | Node earnings inference | Redemption and pool-close amounts are on-chain; node revenue is computable | T1 | [003](003-payments.md#adr-003-payment-model) |
| P-08 | BLAKE3 hash as global identifier | Same content always produces the same hash; repeated requests for a hash are correlatable. No demand signal is published: demand shows only through DHT FIND_VALUE traffic to the K closest nodes and cache-miss timing | T1 | [002](002-content-addressing.md#adr-002-content-addressing) |
| P-09 | Discovery-open content leakage | Every node that gets a discovery open (the candidate set) learns which content hash the requester wants, and the pool and payer address that the open names | T2 | [005](005-protocol.md#discovery-opens) |
| P-10 | Cache miss detection | Discovery opens triggered by cache misses are visible to the targeted DHT candidate set, and DHT FIND_VALUE traffic is visible to nodes close to the hash in keyspace. Both reveal regionally uncommon content | T2 | [001](001-network.md#content-discovery-dht--discovery-open) |
| P-11 | Discovery-to-delivery correlation | The winner's discovery open becomes its paid stream, and a pull from the 30-second candidate cache follows a recent discovery round, so the link between discovery and delivery is observable | T2 | [001](001-network.md#candidate-cache), [005](005-protocol.md#discovery-opens) |
| P-12 | Registry node enumeration | Reading the on-chain `OperatorRegistry` list (`getParticipatingNodes`) enumerates every operator with a run, with its self-reported region. The `NodeRegistered` events and the rows read by address (`getNodeByAddress`) show the other registrations, origins included | T1 | [001](001-network.md#node-discovery-registry) |
| P-13 | GeoIP inference | Self-reported region combined with IP addresses from `multiaddrs` enables geolocation | T2 | [001](001-network.md#node-region-metadata) |
| P-15 | RPC provider query visibility | Registry queries and notice-list polling are visible to the RPC provider. Notice-list polling reads whole regional lists, so it reveals the node's followed regions and no content hash. Each chain's provider sees only that chain's queries | T3 | [architecture.md](architecture.md#architecture-overview) |
| P-17 | Relay connection metadata | iroh relays see source/destination IP pairs and connection timing for relayed connections. They cannot inspect content | T3 | [architecture.md](architecture.md#architecture-overview) |
| P-18 | Unencrypted client key | The client's Ed25519 secret key is stored unencrypted, owner-only (`0600`), as `node.secret` in the client's data directory. File access yields the client's network identity | T4 | [012](012-client.md#iroh-identity-key-ed25519) |
| P-21 | Permanent client NodeId | Ed25519 identity is persistent across sessions; all content requests are correlatable under one identity | T2 | [012](012-client.md#iroh-identity-key-ed25519) |
| P-22 | On-chain settlement volume leakage | Cumulative amount and byte count at `redeem` reveal per-lane delivery volume in 1 MiB increments; their spacing across redemptions reveals session granularity | T1 | [003](003-payments.md#adr-003-payment-model) |
| P-23 | `operator_sig` as content inventory proof | A node's `operator_sig` on a `StreamResponse`, the answer to a discovery open included, is non-repudiable proof that the node served or refused specific content at a specific time. Systematic discovery opens build a per-node content inventory keyed by Ethereum address | T2 | [005](005-protocol.md#signer-binding) |
| P-24 | Origin attestation in DHT records | Every DHT record carries the signed attestation of a seated origin for the hash, so anyone who runs FIND_VALUE for a known hash learns which origin operator attests it, one namespace that it belongs to, and the time and TTL of that attestation | T2 | [022](022-content-discovery.md#origin-attestation) |

### Disposition Summary

| ID | Surface | Disposition | Rationale |
|----|---------|-------------|-----------|
| P-02 | On-chain payment pools | Accept | Registration, the deposit and settlement require on-chain identities and state |
| P-03 | On-chain operator registry | Accept | Required for node accountability and discovery |
| P-04 | ALPN protocol identification | Accept | Standard QUIC behavior; the protocols are not secret |
| P-07 | Node earnings inference | Accept | Inherent to on-chain settlement |
| P-08 | BLAKE3 global identifier | Accept | Fundamental to content-addressed delivery; only protocol-level mixing could remove it |
| P-09 | Discovery-open content leakage | Accept | The delivering node must know the hash. A discovery answer is public information: it shows content availability, the quote and the node identity, and node identities are in a public registry. An open needs a pool and a verified client binding, but a client can bind a new key at no cost, so any party can map availability and quotes by bulk opens. The request rate limit and the short life of an unpaid stream limit the cost of the opens of each peer to the node ([ADR 005 § Request rate limiting](005-protocol.md#request-rate-limiting)). The signature on an answer exists for accountability, not for confidentiality. Decoy opens would hide requests only from non-delivering nodes, at several times the open traffic |
| P-10 | Cache miss detection | Accept | Inherent to discovery opens and DHT lookups for cache-miss pulls |
| P-11 | Discovery-to-delivery correlation | Accept | The paid stream reuses the discovery stream to save a round trip; the observer already sees the discovery open |
| P-12 | Registry node enumeration | Accept | Inherent to any system with discoverable nodes |
| P-13 | GeoIP inference | Accept | The region is public by intent, for client selection ([ADR 001 § Node Region Metadata](001-network.md#node-region-metadata)) |
| P-15 | RPC provider visibility | Mitigate | Operators and clients use several independent RPC providers or a self-hosted node, so no single provider sees every query |
| P-17 | Relay connection metadata | Accept | Standard relay behavior; traffic is end-to-end encrypted |
| P-18 | Unencrypted client key | Mitigate | The client key moves to the platform keychain before mainnet ([ADR 012](012-client.md#iroh-identity-key-ed25519)) |
| P-21 | Permanent client NodeId | Accept | Rotation does not give cross-session unlinkability. The serving node must resolve the signer's Ethereum address to attribute and redeem vouchers, and a T1 observer correlates that address across public pool activity (P-02). The NodeId travels under TLS, so a passive observer correlates by IP regardless. Rotation hides only from participants that complete a handshake and send no request, and that residue already leaks through P-08 and P-10 |
| P-22 | Settlement volume leakage | Accept | Inherent to on-chain settlement; the redemption amount must be public |
| P-23 | `operator_sig` content inventory | Accept | Required for attributable quotes and pull receipts; removing `operator_sig` leaves the quote unattributed |
| P-24 | Origin attestation in DHT records | Accept | Required so that every cached copy traces to a vetted origin. The attestation names no pool, payer or client, and an origin's seats are public already. The link from a hash to one of its namespaces is new public information. It is accepted: the namespace is the publisher's own, and the publisher chooses to publish the hash through it |

## Consequences

### Positive

- One reference for the protocol's privacy posture.
- An explicit disposition for every privacy surface prevents implicit acceptance of unanalyzed risks.
- Adversary-tier framing maps threats to real-world actors, avoiding over- or under-engineering.

### Negative

- Every new protocol feature or message needs a row in [§ Privacy Surface Inventory](#privacy-surface-inventory).
- Some "Accept" dispositions may need revisiting as the threat landscape or regulatory requirements change.
- Application-layer privacy (a content provider's app server data, subscriber analytics) is out of scope.
- The adversary model assumes rational actors; state-level adversaries with traffic analysis may extract more from T1-level data than this analysis suggests.
