# ADR 030: Node Region Self-Attestation

**Date:** 2026-05-14
**Status:** Draft

## Context

Each operator declares a region at registration as `regionHint` on `OperatorRegistry` (see [ADR 001 § Node Region Metadata](001-network.md#node-region-metadata)). The region is an ISO 3166-1 alpha-2 country code. The region belongs to the operator's registry row. Several rows can claim one NodeId ([ADR 003 § NodeId Claims](003-payments.md#nodeid-claims)), so a NodeId has no single region. The `OperatorRegistry` refresh resolves the rows into an `operator address → region` map.

The declared region is load-bearing in one place:

- **Regional notice lists.** A node follows the notice list of its own declared region ([ADR 011 § Followed regions](011-content-takedown.md#followed-regions)).

Everywhere else the region is information ([§ Region is information, not a ranking signal](#region-is-information-not-a-ranking-signal)).

An oracle or a third-party attestation service could check a declared region against the node's physical location. This ADR rejects that path. Self-attested regions are the production posture.

## Decision

### Self-attestation is canonical

A node's region is the value the operator declares at `OperatorRegistry.registerNode` and in `OperatorRegistry.updateRegion` calls ([§ Region update](#region-update)). The protocol accepts it at face value. It has no on-chain IP-geolocation check and no required third-party attestation signature. The contract stores `regionHint` as a `string` and validates only its length. It does not verify that the code names the node's physical location.

### Region is information, not a ranking signal

Ranking uses measured RTT ([ADR 001 § Node Selection Algorithm](001-network.md#node-selection-algorithm)). A node that declares a near region but answers slowly ranks by its slow RTT. A false region therefore gains no rank, and no reputation penalty applies to it. A latency penalty would count the same RTT a second time.

The region has these uses outside the notice lists:

- **Client probe order.** A client in a known region opens rows of its own region first when it samples candidates ([ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)). A false region gains at most a probe. The open measures the RTT, and the RTT ranks the node.
- **Client region allowlist.** A user can restrict discovery to rows that declare listed regions. The filter reads declared values and does not verify them.
- **Geo-diversity tie-break.** A pulling node breaks a ranking tie toward operators of different regions ([ADR 001 § Node Selection Algorithm](001-network.md#node-selection-algorithm)). It reads the region of the operator that the node's signed answer recovers to.
- **Metrics.** A node counts participating operators per declared region.

Each use reads one operator's row. A row that claims another operator's NodeId does not change that operator's region.

### Region update

`updateRegion(string newRegion)` follows the operator-callable shape of `updateMultiaddrs` ([ADR 019 § NAT and Multiaddr Handling](019-node-onboarding.md#nat-and-multiaddr-handling)). The caller must be the operator's registered Ethereum address. The call reverts `RegionHintTooLong` when `newRegion` is longer than `MAX_REGION_HINT_BYTES` (16 bytes). It has no cooldown. On success it sets `regionHint = newRegion` and emits `RegionUpdated(bytes32 indexed nodeId, string oldRegion, string newRegion)`. The `indexed nodeId` matches every other `OperatorRegistry` node event ([ADR 003 § Interface](003-payments.md#interface-additions-to-operatorregistry)).

A node reads its own `regionHint` from `OperatorRegistry` at each notice-list poll ([ADR 011 § Following the mutation ledger](011-content-takedown.md#following-the-mutation-ledger)). A region change moves the node to the new region's list at its next poll.

### Misdeclaration is operator legal exposure, not a protocol offense

Regional notice lists are a compliance affordance for honest operators. They do not enforce against dishonest ones. An operator who misreports its region to avoid a regional list stays subject to the content law of its physical jurisdiction. Courts reach the operator through its TOKEN deposit, its registered Ethereum address and its registered multiaddrs, with no protocol-level geolocation. Every L1 takes this posture toward validator location: the protocol provides the mechanism, and jurisdictions provide enforcement.

A false region, declared at registration or set later, takes the node out of the real region's list ([ADR 011 § Followed regions](011-content-takedown.md#followed-regions)). The protocol does not prevent this. The backstop is off-protocol: the operator's legal exposure in its real jurisdiction. Region misreporting is not a protocol offense. The protocol has no ground truth to measure it against, and a ground truth would need the oracle that this ADR rejects.

### A false region is detectable by third parties

Discovery publishes the node's direct addresses ([ADR 001 § Node Discovery (Registry)](001-network.md#node-discovery-registry)). Anyone can look up the location of those addresses. A third party can therefore find evidence that a declared region is false. IP geolocation is not ground truth: VPN, anycast and multi-region deployments can make it wrong. The evidence can still point to the operator's real jurisdiction. A false region does not protect an operator from the law of its real jurisdiction. Documentation, the website and marketing call a region declared or self-attested. They never call it verified.

[ADR 017](017-privacy.md#adr-017-privacy-analysis) classifies self-reported region (P-03, P-12, P-13) as accepted T2 exposure. The region is public by intent, for client selection. It is inherent to the discoverability of a CDN that serves regional clients.

## Consequences

### Positive

- One concrete decision covers region attestation in [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) and [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow).
- No new external trust root and no new external dependency.
- Operator UX stays simple for honest deployments. VPN, anycast, mobile and multi-region operators get no penalty from an IP-geolocation gate that would misclassify them.
- An honest relocator changes its region in one transaction and follows the new region's list at its next poll.
- `updateRegion` follows the `updateMultiaddrs` shape ([ADR 019 § NAT and Multiaddr Handling](019-node-onboarding.md#nat-and-multiaddr-handling)).

### Negative

- The protocol cannot prevent a misdeclaring node from staying out of the real region's list. The backstop is off-protocol: legal exposure in the real jurisdiction.

### Risks

- **Region-spoofing fleet.** A fleet of rows that declare a client's region gets opened first by that client. Each open measures the real RTT, and the RTT ranks the node, so the fleet gains probes and no rank. The capacity burn of each participating operator ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)) and the registration transaction of each row bound the fleet.

## Cross-ADR Impact

- Reputation ([ADR 008](008-reputation.md#adr-008-reputation-system)) has no region term.
