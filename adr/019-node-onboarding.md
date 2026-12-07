# ADR 019: Node Onboarding and Bootstrapping Flow

**Date:** 2026-04-08
**Status:** Draft

## Context

Existing ADRs specify individual node-lifecycle components in isolation: the TOKEN deposit and participation in [ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn), on-chain registration in [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), NodeId bindings and payment pools in [ADR 003](003-payments.md#adr-003-payment-model), notice-list sync in [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), contract deployment order in [ADR 016](016-contract-interactions.md#adr-016-smart-contract-interaction-model). No single document describes the complete ordered procedure from "operator has a server" to "actively accepting paid delivery requests."

This blocks PoC testnet participation: operators have no canonical reference, and missing or mis-ordered steps produce silent protocol failures (stream timestamps rejected because the clock is unsynchronized; connections refused because the notice lists were not fetched). This ADR defines the authoritative onboarding flow.

## Decision

Node onboarding proceeds in four sequential phases. A node MUST NOT advance to the next phase until all MUST-level requirements of the current phase are satisfied.

```mermaid
flowchart TD
    P1["Phase 1\nPre-flight\n(operator environment)"]
    P2["Phase 2\nOn-chain setup\n(declare + fund + register)"]
    P3["Phase 3\nNode startup\n(sync state, configure)"]
    P4["Phase 4\nAccepting paid delivery\n(open for business)"]

    P1 --> P2 --> P3 --> P4
```

### Phase 1 — Pre-flight (Operator Environment)

Before any on-chain or protocol activity:

1. **Provision server.** Minimum recommended spec: 4 vCPU, 8 GB RAM, 1 TB SSD, 5 TB/month egress. See [ADR 026 § Operator economics](026-tokenomics.md#operator-economics) for operator economics.

2. **Synchronize clock.** The node MUST run NTP (or equivalent) and MUST verify the local clock offset is within 10 seconds of UTC before proceeding. A correct clock underpins voucher freshness and the request timestamp window: a node refuses a request whose timestamp is more than 30 seconds from its clock ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). A skewed clock produces stale vouchers and refused requests.

3. **Generate iroh identity.** Run the node binary's `keys generate` (or equivalent) subcommand. This produces an **ed25519 key pair** whose public key is the iroh `NodeId`. The private key MUST be stored securely:
   - **PoC:** encrypted file on disk (passphrase-protected or operator-managed).
   - **Production:** platform keychain or HSM. See [ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model) for key management guidance (the same tiers apply to node keys).

4. **Prepare Ethereum key.** The operator needs an Ethereum address (`ethAddress`) with sufficient funds:
   - **TOKEN:** enough for the deposit. Each epoch the registry burns `d × k × totalSupply` from it, where `d = max(declaredMbps, floor)` and the floor is at least 100 Mbps ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn), [ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)). The deposit must cover at least one epoch at the current rate for the operator to participate. `decdn setup` funds 26 epochs by default. With `k = 10⁻⁹` and a 1,000,000,000 TOKEN supply, a 100 Mbps seat burns 100 TOKEN per epoch. The deposit earns nothing, and the operator withdraws the unburned rest at any time. Operators may qualify for externally funded operator-onboarding programs (see [ADR 026 § Bootstrap mechanism — pre-seed USDC](026-tokenomics.md#bootstrap-mechanism--pre-seed-usdc)).
   - **Governance-chain gas:** ETH for the Phase 2 transactions. Registration and deposit operations run on the governance chain ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).
   - **Payment-chain gas:** the operator also holds the native gas token on each payment chain where it redeems and sweeps.
   - **Optional USDC:** only required if the operator intends to open outbound payment pools immediately on a payment chain (e.g., to pay origin-backed nodes for cache-miss pulls). Clients open pools that pay the node without any USDC on the node side.

   - **Wallet.** A plain EOA keystore is the documented default, and it is the only wallet that can sign `operator_sig` — a paying client verifies the `StreamResponse` signature off-chain by recovering the signer against the node's registered address, so a Safe-addressed operator cannot complete a paid delivery. A Safe is supported on the cold paths (fund, register, pool open/close, withdraw) because every contract verifies through `SignatureChecker`, but a node cannot serve traffic from a Safe: separating a hot serving key from Safe-custodied funds is unimplemented ([ADR 024 § Unimplemented — Operator Custody While Serving](024-account-abstraction.md#unimplemented--operator-custody-while-serving)). Operators hold the native gas token for gas, the same assumption as the fees above. See [ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support) for the full design and the [Operator Key-Rotation Runbook](appendix-operator-key-rotation.md#appendix-operator-key-rotation-runbook) for the optional EOA → Safe migration and its constraints.

5. **Choose region.** Determine the ISO 3166-1 alpha-2 country code best representing the node's physical location. Self-reported, accepted at face value as the production posture ([ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), [ADR 030](030-node-region-self-attestation.md#adr-030-node-region-self-attestation)). Submitted on-chain as `regionHint`. The node follows the notice list of this region, plus any regions in `[content] regions` ([ADR 011 § Followed regions](011-content-takedown.md#followed-regions)).

6. **Configure origin backend (optional).** If the node will act as an origin-backed
   node (serving specific content from S3/R2/B2/NFS/local disk), configure backend
   credentials and content set before proceeding. An origin registers in
   `OperatorRegistry` with no deposit and never participates
   ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)). Cache-only
   serving is permissionless at the protocol layer: any node may serve cached blobs and
   pass them on for payment, while it holds a live origin attestation for each blob. An origin node
   serves its own backend content only while its operator holds an origin seat, or while it holds a live
   attestation for the hash from another origin. To be recognised as an *authorized origin* for a registered namespace, the
   namespace's publisher must seat the operator via `OriginAssignment.addOrigin`, which
   requires the publisher itself to have been vetted by governance ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)).
   Namespace 0 (`namespaceId == 0`) has no origin role — no operator can be an
   authorized origin for it (see
   [ADR 011 § Namespace 0](011-content-takedown.md#namespace-0)).
   These steps run on the publisher's or governance's timeline, independent of node
   onboarding.

---

### Phase 2 — On-chain Setup

All transactions must be confirmed on-chain before proceeding to Phase 3.

Steps 2.1 and 2.2 assume the operator already holds the TOKEN for its deposit. The operator buys that TOKEN on any exchange or DEX before it runs `decdn setup`. Every Phase 2 call is an ordinary self-custodial transaction that the operator signs.

`decdn setup` runs the whole phase. It asks for the declared capacity (`--mbps`), then runs `declareMbps` when the declaration differs, approve and `fund`, and `registerNode`, in that order. A second run converges: it skips each step that is already done (the capacity is declared, the deposit already meets the target, the node is registered).

An origin runs Step 2.3 only. Registration needs no deposit ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)).

#### Step 2.1: Declare capacity

Call `OperatorRegistry.declareMbps(declaredMbps)` (`decdn node declare --mbps N`). The call reverts above 1,000,000 Mbps. The operator pays for `d = max(declaredMbps, floor)`, and the floor is fixed when the operator joins ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)). During a run, a new declaration takes effect from the next epoch ([ADR 042 § Next-epoch rules](042-participation-and-capacity-burn.md#next-epoch-rules)). The CLI skips the transaction when the capacity is already declared.

Declared capacity is self-attested. No contract checks it against delivery. It buys no traffic: requesters choose holders by their own measurements. It caps the operator's vote credit per epoch at `d × epochLength × 125 000` bytes ([ADR 036 § Formula](036-served-bytes-voting-weight.md#formula)). A higher declaration costs more burn and buys only a higher vote cap.

**Gas:** one small governance-chain transaction.

#### Step 2.2: Fund the deposit

Call `TOKEN.approve(operatorRegistry, amount)`, then `OperatorRegistry.fund(operator, amount)` (`decdn node deposit fund [--epochs N | --amount X] [--for <ADDR>]`). The CLI approves only when the allowance is short. By default it funds 26 epochs: `26 × effectiveMbps(operator) × currentRate()`, all read on chain. `--amount` funds an exact TOKEN amount. `fund` is permissionless, so `--for` funds another operator's deposit from the signer's wallet ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)). A fund from another wallet only adds to the deposit. It never starts a run. The operator starts its run with `registerNode` (Step 2.3), with its own `fund`, or with `rejoin()`.

The deposit earns nothing and gives no vote. Each epoch the registry burns that epoch's charge from it. The operator withdraws the rest at any time with `decdn node deposit withdraw [--amount X] [--to <ADDR>]`, which withdraws the whole deposit by default.

**Gas:** one ERC-20 approval and one `fund`, both on the governance chain.

#### Step 2.3 — Register node

Call `OperatorRegistry.registerNode(nodeId, multiaddrs, regionHint, termsHash, ed25519Signature)` from the operator's Ethereum address.

This single transaction atomically:

- Requires `termsHash == currentTermsHash` and establishes the `nodeId → ethAddress` mapping for response attribution and payment attribution, with `ethAddress = msg.sender`. The operator's transaction carries `termsHash`, so it records the operator's terms acceptance ([§ Operator Safety Obligations](#operator-safety-obligations)).
- Verifies the `ed25519Signature` over `keccak256(abi.encodePacked(nodeId, ethAddress, chainId, registrationNonce[nodeId]))`, proving the operator controls the iroh private key (prevents NodeId squatting). (`ethAddress` is `msg.sender` and `chainId` is `block.chainid` on-chain; this ADR uses operator-perspective names for consistency with the signing pseudo-code below.)
- Records `NodeInfo` and sets `active = true` in the registry. When the NodeId is new to the address, it records the current epoch as the NodeId bind epoch ([ADR 042 § NodeId bind epoch](042-participation-and-capacity-burn.md#nodeid-bind-epoch)).
- Joins the operator from the next epoch when its deposit covers one epoch at the current rate. The join fixes the operator's floor and starts its tenure ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). A node registered without such a deposit joins later through its own `fund` or through `rejoin()`.
- Emits `TermsAccepted(nodeId, termsHash, timestamp)`.

**Constructing `multiaddrs`:** The operator passes each address with `--multiaddr`. Without `--multiaddr`, `decdn setup` and `decdn node register` read `network.external_addrs` from the config file. When the list holds any address, the CLI registers `/ip4|ip6/<address>/udp/<port>/quic-v1` for each entry, with the entry's own port. The CLI does not add the host's addresses to this set. The CLI expands `${VAR}` in an entry, as the daemon does. On a node with no key, a bad entry stops `decdn setup` before key generation. On a node with a key, a bad entry stops `decdn setup` only when a registration is due. It stops the command before the terms prompt and before any transaction. A bad entry stops `decdn node register` before the password prompt. When `network.external_addrs` is not set or is empty, the CLI uses the host's public addresses. For each address family, the CLI reads the source address of the default route. It keeps the address when it is a public IP, and registers `/ip4|ip6/<address>/udp/<network.bind_port>/quic-v1`. The CLI prints the addresses it chose.

- **Hosts with a public IP** (dedicated and cloud servers): the default registers the public address.
- **Hosts behind a port forward or a load balancer** (a NAT forward, a cloud load balancer, a Kubernetes `LoadBalancer` service): the operator sets the public address in `network.external_addrs`. The port is the one peers dial. It can differ from `network.bind_port`. The default registers this address.
- **Hosts behind NAT** (home connections): the route source is a private address, so the default registers no address. Peers reach the node through the relay and hole-punching. An operator who forwards UDP `network.bind_port` sets the forwarded address in `network.external_addrs` or passes it with `--multiaddr`.

See [NAT and Multiaddr Handling](#nat-and-multiaddr-handling) below.

**Constructing the signature:**

```
ed25519Signature = ed25519 sign(nodePrivKey,
                    keccak256(abi.encodePacked(nodeId, ethAddress, chainId, registrationNonce[nodeId])))
```

The `decdn` CLI builds it (`decdn node register` prints the required parameters, signs locally, submits the transaction). The Ethereum key signs only the transaction. That transaction carries `termsHash`, so registration records the operator's acceptance of the current operator terms — see [§ Operator Safety Obligations](#operator-safety-obligations). `registerNode` requires `termsHash == currentTermsHash` and emits `TermsAccepted(nodeId, termsHash, timestamp)` ([ADR 003 § NodeId Binding](003-payments.md#nodeid-to-ethereum-binding)). Rebinding a NodeId later (`bindNodeId`, key rotation) carries no `termsHash`.

**Gas:** about 1M governance-chain gas (includes on-chain ed25519 verification via Solidity library; one-time per node lifetime).

**Emitted events:** `NodeRegistered`, `NodeIdBound(ethAddress, nodeId, boundEpoch)`, and `Joined` when the deposit covers an epoch. Off-chain indexers and other nodes' registry caches pick them up from the governance chain.

### Phase 3 — Node Startup (State Synchronization)

The node process MUST complete all of the following steps before opening any QUIC listener or accepting incoming connections.

#### Step 3.1 — Sync regional notice lists

Snapshot the followed regional lists from the `ContentBlacklist` contract at the governance chain's `safe` block. The node reads the ledger cursor (`mutationCount`) and its own `regionHint` from `OperatorRegistry`. It then pages `tags(region, …)` for each followed region, checked against `tagCount(region)`. The node MUST NOT accept connections until it enforces this snapshot ([ADR 011 § Enumerating the deny-set](011-content-takedown.md#enumerating-the-deny-set)).

The snapshot and its enforcement pass retry on a transient RPC failure. See [Boot-time chain reads](#boot-time-chain-reads) below.

After the snapshot, the node polls the contract's mutation ledger at the `safe` block and applies the new records in order ([ADR 011 § Following the mutation ledger](011-content-takedown.md#following-the-mutation-ledger)). The node keeps its cursor in memory only: every boot builds a complete new snapshot, so a node returning from any downtime is immediately current.

#### Step 3.2 — Build initial node view from on-chain registry

Query `OperatorRegistry.getRegisteredNodes(offset=0, limit=100)` to bootstrap the local node view. For PoC (tens of nodes) a single call suffices; for larger networks, paginate until all registered nodes are fetched. Each page carries `active[i] = isActive(operator)`, the operator's participation in the current epoch, plus `since[i] = participatingSince(operator)` and `boundEpoch[i] = nodeIdBoundEpoch(operator)` for the node's own admission policy.

This registry snapshot is the initial node view. The node projects participation per epoch from it: the participating set changes only at an epoch boundary, and the node reads it again at each boundary ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)). The node keeps the view fresh by reading the snapshot again ([§ Chain state reads](#chain-state-reads)).

If the read fails, the node retries it as [Boot-time chain reads](#boot-time-chain-reads) describes. If the retries do not succeed, the node cannot start: without a node view it cannot take part in DHT lookups or send discovery opens.

#### Boot-time chain reads

Four boot reads must succeed before the node serves. When `blockchain.origin_assignment_address` is not set, there are three. The reads are:

1. The registry snapshot (Step 3.2).
2. The origin-seat snapshot of `OriginAssignment`, only when `blockchain.origin_assignment_address` is set.
3. The `PaymentPool.usdc()` self-check.
4. The notice-list snapshot with its enforcement pass (Step 3.1).

The registry, origin-seat and notice-list reads target the governance chain. The `PaymentPool.usdc()` read targets the payment chain.

- A transient RPC failure does not stop the node. The node retries the read with exponential backoff. The backoff starts at 1 s and doubles on each retry. It does not increase above 60 s.
- One boot deadline applies to all of these reads. The deadline is 10 minutes from the start of the reads. When the next retry cannot start before the deadline, the node exits.
- A deterministic failure stops the node at once. Examples are no contract at the configured address, an ABI mismatch, a revert, a JSON-RPC invalid request, method or params error, and an HTTP 4xx other than 408 and 429 that has no `Retry-After` header.
- A retry delays readiness. It does not open the node to connections: Step 3.1 still gates them.
- The registry and origin-seat snapshots read at one snapshot block. The snapshot block is 256 blocks below the head that the RPC reports. A load-balanced RPC reports the head of its newest upstream. An upstream that is behind that head cannot serve it, but all upstreams can serve an older block. If the contract has no code at the snapshot block, the contract is newer than the margin, and the node reads at the head. If the code read at the snapshot block fails with a JSON-RPC error response that is not a rate limit, but the same read at the head succeeds, the node also reads at the head. A provider that keeps no state at the snapshot block causes this.
- The notice-list snapshot reads at the `safe` block ([ADR 011 § Enumerating the deny-set](011-content-takedown.md#enumerating-the-deny-set)).

The operator-share read (the payment chain pool's immutable `operatorBps`) uses the same retry. It retries for 1 minute at most, inside the same deadline. It runs after the registry and origin-seat snapshots. This limit keeps time for the `usdc()` and notice-list reads that come after it. When it fails, the node does not stop. It holds no operator share and makes no upstream purchase until a later read of `operatorBps` succeeds ([ADR 041](041-refuse-to-serve.md#adr-041-refuse-to-serve-economics)).

#### Chain state reads

The node reads all chain state by `eth_call`. It reads no event log. After boot, each piece of state has its own refresh loop:

| State | Interval | Read | Block |
|-------|----------|------|-------|
| Registry: participating set, `NodeId → operator` bindings, regions, multiaddrs | 5 minutes, and at each epoch boundary | `getRegisteredNodes`, paged | Snapshot block |
| Seated origins | 10 minutes | The full seat set | Snapshot block |
| `ContentBlacklist` tag set | `content_blacklist_poll_interval_sec`, at most 5 minutes | `mutationCount`, own `regionHint`, then `getMutations` for new records | `safe` |
| Payment pools with a live lane | 30 seconds | `getPool` and `getAuthorizations` | Head |

- A peer `NodeId` that the registry view does not hold triggers a registry read before the interval ends. A seat lookup that misses triggers a seat read in the same way. Each trigger runs at most once a minute.
- A failed refresh keeps the state that the node already holds. The next interval tries again.
- A payment pool that the node sees for the first time at admission costs one `getPool` read. A read stays valid for 30 seconds. A pool with no live lane is not read again until a request names it.
- The node learns its own redemptions from the receipts of its own `redeemMany` transactions. It reads `getWatermarks` before each redemption. It reads `getPool` before each redemption to learn whether the pool is closing. It records each sent transaction hash and reads the receipt again after a restart ([ADR 003 § Off-chain voucher state persistence](003-payments.md#off-chain-voucher-state-persistence)).

#### Step 3.3 — Configure local rate

Set the node's `rate_per_mb`, satisfying `rate_per_mb ≤ MAX_RATE_PER_MB`. This rate is advertised verbatim in every `StreamResponse`; the node never raises it to the delivery floor. The floor is the `FeeRouter` price of vote credit, not a quote gate ([ADR 003 § Rate-floor enforcement](003-payments.md#rate-floor-enforcement)): a rate below the floor still sells and settles, and the `FeeRouter` credits fewer vote-weight bytes for it. An operator that wants full vote-weight credit sets `rate_per_mb` at or above the current `deliveryFloor`, but this is a revenue choice, not a protocol requirement. Discovery opens are the canonical rate-discovery channel; a rate change reaches each requester in the next signed answer ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)).

### Phase 4 — Accepting Paid Delivery

After Phases 1–3, the node is fully operational and should accept traffic. Participation makes the node discoverable: from the first epoch of its run, peers reading the `OperatorRegistry` participating set find it and begin sending it discovery opens for content.

After Phase 3, the node can accept connections immediately, even before its run starts and before every peer's registry view reflects it.
**Acceptance criteria (all must hold):**

| # | Check | How to verify |
|---|-------|---------------|
| 1 | Node participates in the current epoch | `OperatorRegistry.isActiveNode(nodeId)` returns `true` |
| 2 | Rate floor loaded | Node has `deliveryFloor` in memory |
| 3 | Notice lists synced | The initial notice-list snapshot and its enforcement pass completed |
| 4 | QUIC listener open | `iroh::Endpoint` bound and listening on configured port(s) |
| 5 | Reachability known | The bring-up reachability log line reports the public address as registered, or reports the node as behind NAT. `decdn_node_public_address` carries the same result. |

A node satisfying all five criteria is ready to:

- Answer discovery opens and accept paid `StreamRequest` messages on `cdn/client/v1`
- Earn USDC via voucher-based payment pools opened by clients and other nodes

#### How criterion 1 is enforced

The daemon does **not** refuse paid delivery when criterion 1 is false. This is
deliberate. The check would be a node reading its own registration status and
choosing to stop selling. An operator who wants to sell without registering
removes the check and rebuilds. A rule that only the honest party obeys is not
an enforcement mechanism, and writing it into the daemon hides that fact.

Criterion 1 is a readiness condition for the operator. It is not a permission
the software grants itself.

Two external mechanisms do the actual work, and both are already in place.

**No governance weight.** `FeeRouter` credits served bytes only while the
operator participates, and caps them per epoch by the capacity the operator
pays for ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)).
An operator that never registered never participates, so every delivered byte
credits zero weight.

**No counterparty.** A client selects an upstream from the on-chain registry.
It recovers each signed answer to the operator address that the registry binds
to the node, and drops an answer that does not recover
([ADR 005 § Signer binding](005-protocol.md#signer-binding)). A node that is
absent from the on-chain registry is absent from the set peers route through,
so the traffic does not arrive.

Both constraints sit outside the seller's process. Neither can be removed by
patching the daemon.

The bring-up binding self-check (§ Operator Safety Obligations) stays advisory
for the same reason. It tells an operator that peers cannot attribute their
node's signed answers and so drop them, which is information they need. It does not gate anything.

**Do not add a serve-side registration gate.** It reads as defence in depth and
is not: it constrains only operators who were never the threat, and it adds a
code path that must be maintained and tested for a condition the protocol
already answers elsewhere.

### NAT and Multiaddr Handling

iroh handles NAT traversal transparently via QUIC hole-punching and relay fallback. Operators need not configure port forwarding.

**Address lifecycle:**

1. On startup, the node binds `network.bind_port` on both address families: `0.0.0.0:PORT` and `[::]:PORT`. The IPv4 bind is required. The IPv6 bind is optional. A host without IPv6 starts on IPv4 only and logs a warning.
2. iroh discovers the node's addresses. iroh also advertises each `network.external_addrs` address. The node publishes its relay URL and its public IP addresses in its pkarr record ([ADR 001 § Node Discovery](001-network.md#node-discovery-registry)). iroh updates the record when an address changes.
3. At bring-up, the node logs its reachability once and sets `decdn_node_public_address`. A node with a public address on its default route is public. A node with a `network.external_addrs` address is public too. Its public addresses are then the configured addresses only, and the host's own addresses do not count. A public node warns when its registry `multiaddrs` do not carry one of these addresses. The warning names each missing address with its own port. A node without a public address is behind NAT, and relayed inbound is expected for it.
4. If hole-punching fails, iroh uses a relay server as fallback. The relay URL is not registered on-chain.

**Multiaddr registration:** registration writes the addresses from [Constructing `multiaddrs`](#phase-2--on-chain-setup). The registry record needs no update on a stable host.

**Multiaddr refresh:**

- The operator runs `decdn node update-multiaddrs` when the host's public address changes, or when the bring-up line names a missing address. The node does not submit the update itself. The pkarr record carries the new address in the meantime.
- When a forwarded or load-balancer address changes, the operator updates `network.external_addrs` and restarts the node. The pkarr record then carries the new address. The operator also runs `decdn node update-multiaddrs` for the registry record.
- A governable cooldown prevents rapid address flipping by a compromised key ([ADR 003 § Multiaddr Update Policy](003-payments.md#multiaddr-update-policy)).

**Multiaddr encoding:** `multiaddrs` is a packed `bytes` field: a sequence of `(uint16 length, bytes data)` entries. Each entry is a QUIC multiaddr string (e.g., `/ip4/203.0.113.10/udp/4433/quic-v1`). A dual-stack node registers one entry per family on the same port (e.g., `/ip4/203.0.113.10/udp/4433/quic-v1` and `/ip6/2001:db8::10/udp/4433/quic-v1`). Maximum total size: 1,024 bytes (governable).

### Re-Onboarding after Deregistration

`deregisterNode` (`decdn node deregister`) ends the operator's run and its floor. The deposit stays in the registry, settled through the current epoch, and the operator withdraws it with `decdn node deposit withdraw`. A pause never blocks `deregisterNode` or `withdraw` ([ADR 042 § Pause](042-participation-and-capacity-burn.md#pause)).

A node that deregistered must re-onboard. The flow is identical to initial onboarding with three differences:

1. **Tenure restarts.** The new run starts in the epoch after the re-registration, and `participatingSince` moves to it. The `age_ramp` ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)) restarts with it. The join takes the live `minDeclaredMbps` as the new floor ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)).

2. **`registrationNonce` is incremented.** On deregistration, `registrationNonce[nodeId]` is incremented. The operator must sign a fresh `ed25519Signature` with the new nonce before calling `registerNode` again.

3. **The deposit and declaration stay.** The declared capacity survives deregistration. A deposit left in the registry that covers one epoch at the current rate rejoins the operator through `registerNode`. Otherwise the operator funds it first (Step 2.2).

A lapse is different from a deregistration. A lapsed operator stays registered but out of the participating set, also when the rate later falls. It comes back only through its own `fund` or `rejoin()` (`decdn node deposit fund` from the operator's key, or `decdn node deposit rejoin`), from the next epoch, with a new tenure ([ADR 042 § Lapse](042-participation-and-capacity-burn.md#lapse)).

If the node's iroh identity was replaced (key rotation), use `OperatorRegistry.bindNodeId()` after re-registration to associate the new `nodeId` with the same `ethAddress` (see [ADR 003 § NodeId Binding](003-payments.md#nodeid-to-ethereum-binding)). The old `nodeId` mapping is cleared.

### Operator Safety Obligations

Cache-and-serve operators handle third-party content the network does not inspect. The protocol is content-agnostic by design: it defines no on-chain content gate and no protocol offense for failing to run any particular content-screening pipeline, because there is no on-chain ground truth for whether an off-chain pipeline runs — the same reason region attestation rejects an oracle ([ADR 030 § Self-attestation is canonical](030-node-region-self-attestation.md#self-attestation-is-canonical)). Leaving safety duties wholly discretionary is nonetheless a hazard: an operator that runs no screening is more exposed to the criminal-content statutes that copyright safe harbors do not reach, and one operator's incident damages the whole network's standing. Onboarding therefore records an **acknowledged operator duty** rather than a silent discretion, without adding any content primitive to the protocol.

**Acceptance at registration.** Accepting the network's operator terms is a precondition of registration. The terms ship as text embedded in the node software; `decdn node register` (and `decdn setup`) displays them and requires an explicit affirmative acknowledgement before proceeding — registration does not continue without it. Acceptance is carried in the registration transaction the operator signs at [Step 2.3](#step-23--register-node): its calldata carries `termsHash = keccak256(termsText)`, and the contract emits `TermsAccepted(nodeId, termsHash, timestamp)`. The displayed text is the exact preimage of the hash, so the operator assents to precisely the bytes recorded on-chain — there is no external document to fetch or substitute.

**Governance-canonical terms version.** `OperatorRegistry` holds the canonical `currentTermsHash` as a governance parameter, swapped through `setCurrentTermsHash` under `GOVERNANCE_ROLE` (`DecdnGovernor` after timelock) — the same control surface as the other tunable parameters, with no privileged owner path. Registration enforces the current version: `registerNode` reverts if the submitted `termsHash` does not equal `currentTermsHash`. A hash carries no `[floor, ceiling]` safety rail because it has no monotonic direction; the rail is instead a governance norm that every proposal setting `currentTermsHash` references the document text and its review record. Governance *adopts* the canonical version — it does not author or adjudicate the wording. A terms revision is therefore an ordinary parameter change: the network may launch with an initial version and adopt a reviewed successor later by bumping the hash, with no contract migration.

Enforcement is evaluated **at registration only**. A later bump of `currentTermsHash` binds new registrants; operators already registered under a prior version keep their recorded acceptance, which continues to evidence notice and assent at the time they joined. Tooling may prompt existing operators to re-accept a new version, but the cache-serving role does not require it.

Registration-time-only on-chain enforcement does not freeze an operator's obligations at their accepted version. The terms bind each operator to revisions adopted through the canonical governance process, so governance retains authority to act on a breach of the *current* terms, for example by unseating a breaching origin ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)), regardless of which `termsHash` an operator's on-chain record carries. The recorded hash fixes the version a node *assented to*, not the ceiling of what governance may enforce.

**Globally applicable terms.** The terms bind operators across jurisdictions without prescribing any single jurisdiction's mechanism. Three layers carry this:

1. **Acknowledgement of applicable law.** The operator represents awareness of, and commitment to comply with, the content laws applicable to them, including any mandatory reporting obligations for illegal content in their jurisdiction. This incorporates each operator's own law by reference rather than naming one regime, so the same text is valid everywhere.
2. **Region-routed obligations.** Jurisdiction-specific duties attach through the operator's declared `regionHint` ([ADR 030](030-node-region-self-attestation.md#adr-030-node-region-self-attestation)) and the notice list of the corresponding regional body ([ADR 011 § Followed regions](011-content-takedown.md#followed-regions)). An operator with obligations in more than one jurisdiction follows each of their lists through `[content] regions`. The region declaration is the routing key; the universal text stays generic.
3. **Universal knowledge-triggered floor.** The operator commits that, on actual knowledge that specific content is illegal, they will cease serving it and report it where their law requires. The floor is knowledge-triggered, not a mandate to run proactive scanning — proactive scanning is lawful in some jurisdictions and constrained in others, so it is not imposed in the universal text.

Mechanism-specific guidance — particular hash-match databases, reporting endpoints such as national CSAM hotlines — is region-scoped operator documentation, deliberately kept out of the hashed terms so the canonical text and its hash stay stable across jurisdictions. Every clause is phrased as an operator duty ("the operator will…"), never as a network guarantee; the network does not represent that any content is screened.

**Two compliance paths.** The duty is universal, but operators meet it through different postures:

- **Cache operators** accept the terms; their content surface is governed reactively — content that lands in cache leaves it when its publisher withdraws the origin attestation, when the operator's region lists its tag in [`ContentBlacklist`](011-content-takedown.md#regional-notice-lists), or when the operator adds it to its own local denylist. The cache role itself is content-addressed and permissionless: a node does not pre-authorize a serve by inspecting which namespace a request names (the `namespaceId` is a routing hint, [ADR 002 § Hash-to-namespace association](002-content-addressing.md#hash-to-namespace-association)).
- **Authorized origins** are seated by a governance-vetted publisher through [ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority); the network can condition that authorization on continued acceptance of the current terms, concentrating the heavier ongoing duty on the smaller, accountable origin set rather than on every cache operator.

**What the record is and is not.** The on-chain `TermsAccepted` record is evidence of notice and assent and a basis for governance to act on a breach. It is not proof that any screening runs — the protocol cannot verify off-chain behavior and deliberately does not try. Its value is to foreclose the unaware-operator posture and give the network a documented operator-duty floor, while substantive enforcement remains with the operator's own jurisdiction.

## Consequences

### Positive

- Operators have a single, ordered reference for joining the PoC testnet.
- A node participates from the epoch after its deposit covers one epoch, so every peer sees the same participating set for a whole epoch.
- All startup prerequisites (rate floor, notice lists, registry) are explicitly ordered, eliminating a silent-failure class.
- The acceptance criteria table (Phase 4) provides a machine-checkable health signal for readiness probes and operational monitoring.
- Re-onboarding after deregistration is explicitly covered, preventing nonce confusion.
- Onboarding records an explicit operator-duty floor, foreclosing the unaware-operator posture without adding any on-chain content gate.
- Terms versioning is an ordinary governance parameter (`currentTermsHash`), so the network can launch with an initial version and adopt a reviewed successor by a hash bump, with no contract migration.

### Negative

- Phase 2 requires up to four ordered on-chain transactions (`declareMbps`, `approve`, `fund`, `registerNode`), each confirmed before the node can start. Operator tooling must handle nonce management across them.
- Multiaddr registration before iroh starts requires either a static IP/port (suitable for most VPS deployments) or a two-step workflow (start node, observe addresses, then register or update).
- Cold-start reputation (0.5, a 4× score penalty vs. a reputable node) means new nodes must price aggressively or build a track record before they compete for traffic. This is a known and accepted property of [ADR 008](008-reputation.md#adr-008-reputation-system).
- The `TermsAccepted` record evidences assent, not compliance; substantive screening remains unverifiable on-chain and is enforced only by the operator's jurisdiction.
- Enforcing the current terms hash at registration means an un-upgraded CLI carrying a stale `termsHash` cannot register until it updates to the current terms text.

## Deferred & Open

- **Node onboarding CLI tool.** A `decdn setup` command that walks through Phases 1–2 interactively, generates keys, builds the `registerNode` calldata, and submits the transactions would reduce operator error significantly.
- **Automated multiaddr refresh.** The node runtime should watch `Endpoint::direct_addresses()` and call `updateMultiaddrs` automatically on change.
