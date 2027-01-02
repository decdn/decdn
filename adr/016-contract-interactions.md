# ADR 016: Smart Contract Interaction Model

**Date:** 2026-05-27
**Status:** Draft

## Context

The deCDN deploys multiple interacting smart contracts with cross-contract calls, role-based access control, and funds custody. Individual contracts are specified across [ADR 003](003-payments.md#adr-003-payment-model), [ADR 009](009-governance.md#adr-009-governance-model), [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), [ADR 026](026-tokenomics.md#adr-026-tokenomics) and [ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn). This ADR maps the full interaction surface: who calls whom, which contracts hold funds, and who is authorized to do what. It is the single reference for security audits and implementation, and the canonical home of the `OperatorRegistry` surface and of every governance parameter.

## Decision

### Deployment Tiers

The contracts run on two kinds of chain.

- **Governance chain.** Ethereum L1. It holds TOKEN, the operator deposits, governance and the fee recipient.
- **Payment chain.** Any EVM chain with native 6-decimal USDC and Circle CCTP V2, other than the governance chain. Ethereum is not a payment chain, because CCTP refuses a burn to its own chain. A payment chain holds only `PaymentPool` and USDC. Many payment chains run at the same time.

| Chain | Contracts |
| --- | --- |
| Governance chain | `Token` (or `BetaToken` on the closed beta), `OperatorRegistry`, `ContentBlacklist`, `OriginAssignment`, `PublisherRegistry`, vetting policies, `DecdnGovernor`, `TimelockController`, `FeeRouter` |
| Payment chain | `PaymentPool` |

One interface crosses between the tiers.

- **The sweep.** A bridge transfer from a payment chain to the governance chain. It carries the protocol share (USDC), which is the service fee, and no other data.

`PaymentPool` keeps one fee total, `unsweptFees`, over all operators. `PaymentPool.sweep()` sends the whole total in one bridge transfer. The bridge mints the USDC to `FeeRouter`. `FeeRouter.forward()` then pays it to the fee recipient ([§ Contract: FeeRouter](#contract-feerouter)). Any account can make each of the three calls: the sweep, the bridge receive and the forward.

**A sweep has a minimum.** `sweep()` reverts while the fee total is below `MIN_SWEEP`, an immutable of each pool that is never zero (25 USDC in the reference deployment). Each sweep needs its own receive on the governance chain, and two bridge messages cannot merge there. Without a minimum, any account could split the fee into transfers that cost more gas to receive than they carry.

**The payment path is immutable.** `PaymentPool.sweepRecipient` is the governance-chain `FeeRouter`, and it is a constructor immutable. No setter re-points it, so governance cannot divert the sweep. A changed link is a redeploy. The pool deploy checks `sweepRecipient` against the `FeeRouter` in the governance-chain manifest, because USDC that a sweep mints to a wrong address is lost. The governance-chain deploy checks the router's USDC address and the fee recipient after the handoff.

**The two tiers are two chains.** Circle CCTP refuses a burn to its own chain. A testnet deployment with real CCTP puts the governance contracts on Ethereum Sepolia and the pool on Arbitrum Sepolia. A local deployment on one chain uses `LoopbackCctp`, which plays both sides of CCTP and checks no attestation. It is for local use only.

#### Bridge variants

`FeeRouter` knows no bridge protocol. A bridge mints or transfers USDC to it, and the router needs no call when the USDC arrives. USDC from any other source also only pays the fee recipient, so `FeeRouter` keeps no list of pools and no per-caller state.

The reference pool burns over CCTP V2 with `depositForBurn`. It sets `mintRecipient` to `sweepRecipient`, a zero `destinationCaller` and no hook data. Any account passes the attested message to `MessageTransmitterV2.receiveMessage`, which mints the USDC to `FeeRouter`. CCTP nonce tracking makes each sweep land once.

To add a bridge, deploy a `PaymentPool` variant for that bridge on the payment chain. `FeeRouter` does not change, and no proposal is needed. Every `PaymentPool` variant shares one base and one external interface. Only the bridge call inside `sweep` differs.

**Accepted limits.**

- **A remainder can wait in a pool contract.** A pool contract that nodes no longer use can hold a fee total below `MIN_SWEEP`. Any account can recover it. The account opens a pool in that contract and redeems its own voucher, which raises the fee total to `MIN_SWEEP`. Then `sweep` sends the whole total. The account gets the operator share back, so its cost is gas and the missing part of the service fee. This needs a new deposit, so it does not work while `openPool` and `topUp` are paused. It also does not work after CCTP leaves the payment chain. Then the remainder stays in the contract. It is less than `MIN_SWEEP` for each pool contract.
- **The bridge can cap one burn.** Circle caps one CCTP burn. The cap on Arbitrum One is 10,000,000 USDC. A sweep sends the whole total, so a fee total above the cap does not sweep until Circle raises the cap. The sweep reverts and the total stays in the pool. Any account can sweep long before that point.
- **A paused router still receives.** A receive mints USDC to `FeeRouter` while the router is paused. The USDC waits there until the pause ends.
- **A new fee recipient gets the waiting balance.** `forward()` pays the recipient of that moment. After `setFeeRecipient`, the balance that is not forwarded goes to the new recipient. Any account can call `forward()` before the change executes.

A chain becomes a payment chain when it meets the rule in [the admission appendix](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission). The payment side has no governance. Every `PaymentPool` parameter is an immutable constructor argument, and a `PaymentPool` reads no `OperatorRegistry` state. Governance reaches payment chains only through the fee recipient on the governance-chain `FeeRouter`.

### Contract Inventory

deCDN contracts use audited [OpenZeppelin Contracts](https://docs.openzeppelin.com/contracts/) components where applicable, to minimize custom security-critical code. All ERC-20 interactions use `SafeERC20`. The full surface ships in a single audit pass. The economic parameters are governance-tunable from day one ([§ Tunable Economics](#tunable-economics)).

| Contract | Deploys on | ADR | Holds Funds | Token Types | OZ Base Contracts and notes |
| --- | --- | --- | --- | --- | --- |
| TOKEN (ERC-20) | Governance chain | [026](026-tokenomics.md#adr-026-tokenomics) | No | — | `ERC20`, `ERC20Burnable`, `ERC20Permit`. Mints 1,000,000,000 once to `initialHolder` in the constructor ([ADR 026 § Supply and distribution](026-tokenomics.md#supply-and-distribution)). No mint after construction, so supply only falls. `ERC20Votes` is omitted: vote weight comes from `OperatorRegistry` ([ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)) |
| BetaToken | Governance chain (closed beta only) | [042](042-participation-and-capacity-burn.md#beta-token) | No | — | `ERC20`, `ERC20Burnable`. The closed-beta TOKEN, with no value and restricted transfers |
| OperatorRegistry | Governance chain | [042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn) | Yes | TOKEN | `AccessControl` (via `GovernedAccessControl`), `ReentrancyGuard`, `SunsettingPausable`, `Checkpoints` (via `DeclaredMbpsHistoryLib`), `SignatureChecker` (the `migrate` acceptance). Node registry, NodeId claims, TOKEN deposits and the capacity burn ([§ Contract: OperatorRegistry](#contract-operatorregistry)). Takes its token in the constructor, so `Token` and `BetaToken` share its bytecode |
| PaymentPool | Payment chain | [003](003-payments.md#paymentpool) | Yes | USDC | `ReentrancyGuard`, `EIP712`, `SunsettingPausable` with an immutable `pauser`. No registry read, no governance, no roles |
| FeeRouter | Governance chain | [026](026-tokenomics.md#fee-split) | Yes, between a receive and the next `forward` | USDC | `AccessControl` (via `GovernedAccessControl`), `ReentrancyGuard`, `SunsettingPausable`. Keeps no weight state and reads no other contract |
| ContentBlacklist | Governance chain | [011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) | No | — | `AccessControl`. No external calls, no funds, not pausable ([ADR 011 § Regional notice lists](011-content-takedown.md#regional-notice-lists)) |
| PublisherRegistry | Governance chain | [002](002-content-addressing.md#adr-002-content-addressing) | No | — | `AccessControl`. Pure storage bookkeeping with no external calls |
| OriginAssignment | Governance chain | [011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) | No | — | `AccessControl`, `ReentrancyGuard`. Delegates vetting to a swappable `IVettingPolicy`. `addOrigin` reads `isRegistered`, so an origin with no deposit can be seated ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)). Not pausable |
| ManualVettingPolicy | Governance chain | [011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) | No | — | `AccessControl`, `EIP712`. The genesis `IVettingPolicy` ([ADR 011 § Vetting policies](011-content-takedown.md#vetting-policies)). Pure storage bookkeeping with no external calls |
| DecdnGovernor | Governance chain | [009](009-governance.md#adr-009-governance-model), [036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight) | No | — | OZ `Governor` + `GovernorCountingSimple`, `Checkpoints`, `SignatureChecker` (vote delegation). Constructor `(operatorRegistry, timelock)`, both immutable. Custom capacity vote source ([ADR 036 § Formula](036-capacity-voting-weight.md#formula)); OZ `GovernorVotes` / `GovernorVotesQuorumFraction` are not used. Schedules, executes and cancels through its own Timelock; `relay` reverts `RelayDisabled`, and it has no Timelock setter. Fixed values in [§ Tunable Economics](#tunable-economics) |
| TimelockController | Governance chain | [009](009-governance.md#adr-009-governance-model) | No (the deploy refuses it as the fee recipient) | — | OZ `TimelockController`, no custom code. Holds `GOVERNANCE_ROLE` on every role-gated contract |

#### Contract Architecture (classDiagram)

`PaymentPool` lives on a payment chain; every other contract lives on the governance chain. `FeeRouter` is only the fee-recipient router. There is no separate emissions contract.

```mermaid
classDiagram
    class PaymentPool {
        +openPool(deposit)
        +topUp(poolId, amount) : any caller
        +setIssuer(poolId, issuer)
        +revokeIssuer(poolId, issuer)
        +redeemMany(batches) : voucher + optional chain preimage
        +sweep()
        +closePool(poolId)
        +reclaim(poolId)
        immutables : usdc, tokenMessenger, sweepRecipient, sweepDomain, disputeWindow, operatorBps, minDeposit, MIN_SWEEP, pauser
    }
    class FeeRouter {
        +forward() : any caller
        +setFeeRecipient(addr)
        immutables : usdc
    }
    class OperatorRegistry {
        +fund(operator, amount) : any caller
        +withdraw(amount, to)
        +rejoin()
        +declareMbps(mbps)
        +registerNode(nodeId, ...)
        +migrate(newAddress, acceptance)
        +scaleK(bps, epoch)
        +poke(operator)
        +isParticipating(op, epoch)
        +participatingSince(op)
        +declaredMbpsAtEpoch(op, epoch)
        +totalDeclaredMbpsAtEpoch(epoch)
    }
    class Token {
        +burn(amount)
    }
    class Governor {
        +propose()
        +vote()
        +execute()
    }
    class FeeRecipient

    PaymentPool ..> FeeRouter : CCTP sweep (cross-chain USDC mint)
    FeeRouter ..> FeeRecipient : forward() whole USDC balance
    OperatorRegistry ..> Token : transferFrom / transfer / burn
    Governor ..> OperatorRegistry : declaredMbpsAtEpoch / totalDeclaredMbpsAtEpoch / isParticipating / participatingSince
```

#### Tunable Economics

This section is the canonical list of governance parameters. Every tunable parameter is a governance-chain parameter under `GOVERNANCE_ROLE` (the `TimelockController`), except `currentTermsHash`, which the `FOUNDATION_ROLE` holder sets. Each setter checks its bounds in the contract, whoever calls it. Governance cannot move a bound. A payment chain has no tunable parameter. [ADR 009 § Governable Parameters with Safety Bounds](009-governance.md#governable-parameters-with-safety-bounds) gives the rationale for each bound, and [ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters) covers the burn.

| Parameter | Contract (setter) | Launch value | Bounds |
| --- | --- | --- | --- |
| `k` | `OperatorRegistry` (`scaleK(bps, epoch)`) | `LAUNCH_K` (deploy input, 18 decimals) | Above 0. `epoch` must be the current epoch, and the result must be 50% to 120% of `k` at the start of that epoch. Applies from the next epoch. No fixed range ([ADR 042 § k](042-participation-and-capacity-burn.md#k)) |
| `minDeclaredMbps` | `OperatorRegistry` (`setMinDeclaredMbps`) | 100 Mbps | [100, 1000] Mbps. A raise reaches only operators that join after it ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)) |
| `currentTermsHash` | `OperatorRegistry` (`setCurrentTermsHash`, `FOUNDATION_ROLE`) | Deploy input | Any non-zero `bytes32` ([§ Operator-terms acceptance](#operator-terms-acceptance)) |
| `feeRecipient` | `FeeRouter` (`setFeeRecipient`) | `FEE_RECIPIENT` (deploy input) | Non-zero. Never the Timelock. A sensitive proposal ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)) |
| `voteCapBps` | `DecdnGovernor` (`setVoteCapBps`) | 1000 (10%) | [100, 1000], decrease-only ([ADR 036 § Governable parameters](036-capacity-voting-weight.md#governable-parameters-with-safety-bounds)) |
| `ageRampMonths` | `DecdnGovernor` (`setAgeRampMonths`) | 6 | [1, 24] |

`voteCapBps` and `ageRampMonths` are checkpointed, so a proposal reads the values at its snapshot.

**Fixed governance values.** These are constants of the deployed contracts, not parameters.

| Value | Setting |
| --- | --- |
| Clock | Timestamp (ERC-6372 `mode=timestamp`) |
| Voting delay | 1 day |
| Voting period | 7 days |
| Proposal threshold | 0.1% of the network capacity total at the snapshot |
| Quorum | 4% of the network capacity total at the snapshot, in votes for and abstain |
| Sensitive proposal | `for ≥ 2/3 × (for + against + abstain)`, votes for of at least 20% of the network capacity total, and a Timelock delay of at least 7 days ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)) |
| Timelock `minDelay` | 48 hours |
| Epoch length | 7 days |
| `MAX_DECLARED_MBPS` | 1,000,000 Mbps |
| `MAX_MULTIADDR_SIZE` | 1024 bytes |
| `MAX_ORIGINS_PER_NAMESPACE` | 10 (bounds the seat lists that nodes read) |
| `pauseDeadline` | 365 days after each contract's construction |

No contract limits the multiaddr update rate or the namespaces of a publisher.

**Payment-chain immutables.** `operatorBps` (9000 in the reference deployment), `disputeWindow` (48 hours), `minDeposit` (0, dormant) and `MIN_SWEEP` (25 USDC) are immutables of each `PaymentPool` ([ADR 003 § Initial deployment values](003-payments.md#initial-deployment-values)). Governance cannot lower the operator share.

**Weight is priced by the capacity burn.** `FeeRouter` pays every fee to the fee recipient and credits nothing. The burn of `d × k × supply` TOKEN each epoch is the price of vote weight ([ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)).

#### Contract: FeeRouter

```solidity
interface IFeeRouter {
    // Pays the router's whole USDC balance to `feeRecipient`. Any caller
    // may call it. Credits no weight. Reverts on a zero balance or while
    // paused.
    function forward() external;

    // The address `forward` pays.
    function feeRecipient() external view returns (address);

    // Rejects the zero address and its caller, the Timelock
    // (`RecipientIsGovernance`). A proposal that calls it is sensitive.
    function setFeeRecipient(address newAddr) external;

    // `pause()` blocks `forward`. A sweep still mints to the router, and
    // the USDC waits until unpause.
    function pause() external;
    function unpause() external;

    event Forwarded(address indexed recipient, uint256 amount);
    event FeeRecipientUpdated(address indexed oldAddr, address indexed newAddr);
}
```

- **No weight state.** `FeeRouter` keeps no epoch, no byte counter and no list of pools, and reads no other contract. The chain cannot verify that bytes were served, and USDC can arrive from any source, so no fee changes any vote weight.
- **Fee recipient from genesis.** The constructor `(usdc, feeRecipient, admin)` rejects zero addresses, so every fee has a destination.
- **One forward for many sweeps.** `forward()` pays the whole balance, so several receives need one `forward()`. The receive and the forward are separate transactions, and each can wait for cheap gas.

##### Interface: PaymentPool (payment chain)

[ADR 003 § PaymentPool](003-payments.md#paymentpool) is the canonical `PaymentPool` interface. `PaymentPool` has no `OperatorRegistry` reference, no roles, and no governance. It names the `FeeRouter` only as the address that a sweep mints to. It holds deposits plus the unswept protocol share, which `unsweptFees` tracks. `pause()` by the immutable `pauser` blocks `openPool` and `topUp`. `redeemMany`, `sweep`, `closePool` and `reclaim` never pause.

##### No proxy deployment patterns

No deCDN contract uses a proxy (upgradeable) deployment pattern. An upgrade deploys new contracts at new addresses with state migration. EIP-712 domain separators computed in constructors therefore stay valid for each contract's lifetime.

**Carve-out for non-signing helper addresses.** The immutability constraint applies only to the addresses that name an EIP-712 domain: `PaymentPool` (vouchers), `ManualVettingPolicy` (vetting approvals) and `OperatorRegistry` (the off-chain `StreamResponse`, `OriginAttestation` and client-binding signatures, [ADR 005 § Signer binding](005-protocol.md#signer-binding)). Helper addresses, such as `OriginAssignment`'s vetting policy (`setVettingPolicy`, `FOUNDATION_ROLE`) and `FeeRouter.feeRecipient` (a sensitive proposal), may be re-pointed, because they are not domain-separator inputs.

**Build toolchain:** [Foundry](https://book.getfoundry.sh/) (forge, cast, anvil) for compilation, testing, and deployment.

#### Contract: OperatorRegistry

`OperatorRegistry` holds the node registry, each operator address's NodeId claim, and each operator's TOKEN deposit. [ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn) specifies the deposit, the burn and participation. Its surface:

| Group | Functions | Pause |
| --- | --- | --- |
| Deposit | `fund(operator, amount)` (any caller; a caller other than the operator pays at least one epoch), `withdraw(amount, to)` (`type(uint256).max` withdraws all), `rejoin()` | Never paused |
| Settlement | `poke(operator)` and `poke(operators[])` (any caller; settle charges through the current epoch with one burn per call) | Never paused |
| Capacity | `declareMbps(mbps)` (at most `MAX_DECLARED_MBPS`; the new `d` applies from the next epoch; during a run, a raise reverts `InsufficientDeposit` unless the deposit covers one epoch of the new `d`) | A raise is paused; a keep or a cut is not |
| Registry | `registerNode(nodeId, multiaddrs, regionHint, termsHash)`, `bindNodeId(nodeId)`, `updateMultiaddrs(multiaddrs)`, `updateRegion(newRegion)`, `migrate(newAddress, acceptance)` | Paused |
| Exit | `deregisterNode()` (ends the run; the deposit stays withdrawable) | Never paused |
| Governance | `scaleK(bps, epoch)`, `setMinDeclaredMbps` (`GOVERNANCE_ROLE`); `setCurrentTermsHash` (`FOUNDATION_ROLE`); `pause` / `unpause` (`PAUSER_ROLE`, admined by `FOUNDATION_ROLE`) | Not applicable |
| Registry views | `getParticipatingNodeCount()`, `getParticipatingNodes(offset, limit)`, `getNodeByAddress(op)`, `getNodesByAddress(ops)`, `nodeIdOf(op)`, `addressToNodeId(op)`, `maxMultiaddrSize()` | Not applicable |
| Participation views | `isRegistered`, `isParticipating(op, e)`, `isActive(op)`, `participatingSince(op)`, `declaredMbpsAtEpoch(op, e)`, `totalDeclaredMbpsAtEpoch(e)`, `nodeIdBoundEpoch(op)`, `migratedTo(op)` | Not applicable |
| Burn views | `k`, `minDeclaredMbps`, `currentRate()`, `cumulativeRate(e)`, `projectedDeposit(op)`, `depositOf(op)`, `declaredMbps(op)`, `floorMbps(op)`, `effectiveMbps(op)`, `migrationDigest(from, newAddress)`, `epochLength()`, `startEpoch` | Not applicable |

Every call that settles an account appends the rate index, charges the operator, and burns the settled charges from the registry's own balance with `ERC20Burnable.burn` as its last step ([ADR 042 § The rate index and the lazy charge](042-participation-and-capacity-burn.md#the-rate-index-and-the-lazy-charge)). The token must be burnable.

Events: `Funded`, `Withdrawn`, `Charged`, `Joined`, `Lapsed`, `Left`, `EffectiveMbpsUpdated`, `MbpsDeclared`, `KScaled`, `MinDeclaredMbpsUpdated`, `Migrated`, `NodeRegistered(nodeId, ethAddress, multiaddrs, regionHint)`, `NodeIdBound(ethAddress, nodeId, boundEpoch)`, `NodeMultiaddrUpdated(nodeId, multiaddrs)`, `NodeDeregistered(nodeId)`, `RegionUpdated(nodeId, oldRegion, newRegion)`, `TermsAccepted(nodeId, termsHash, timestamp)`, `CurrentTermsHashUpdated(oldHash, newHash)`.

##### Node registry

Each registered operator has one `NodeInfo` row: `nodeId`, `ethAddress`, `active`, `multiaddrs` and `regionHint`. `active` means registered. Participation is separate per-operator account state ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)).

- **`registerNode`** needs no deposit. It requires `termsHash == currentTermsHash`, a non-zero `nodeId`, `multiaddrs` of at most `MAX_MULTIADDR_SIZE` bytes, and a `regionHint` of at most 16 bytes. It records the `nodeId` as the claim of `msg.sender` and emits `NodeRegistered`, `NodeIdBound` and `TermsAccepted` in the same transaction. A deposit that covers one epoch also joins the caller from the next epoch ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)).
- **`multiaddrs`** is a packed array of `(uint16 length, bytes data)` QUIC multiaddr entries, parsed off-chain. `updateMultiaddrs` has no rate limit: the caller pays gas for every update.
- **`regionHint`** is a self-reported, unverified ISO 3166-1 alpha-2 code. `updateRegion` is length-checked with no cooldown.
- **`deregisterNode`** sets `active = false` and ends its run of participation (`Left`), which removes the operator from the paged list. It keeps the NodeId claim and the deposit. A full exit is `deregisterNode` followed by `withdraw(type(uint256).max, to)`.
- **Tenure** follows participation. `participatingSince(operator)` returns the first epoch of the current run. A lapse, an early end, a deregistration or a `migrate` restarts it ([ADR 036 § Behaviors that follow from the formula](036-capacity-voting-weight.md#behaviors-that-follow-from-the-formula)).

- **The paged list.** `getParticipatingNodes` pages the operators with a run: a join adds the operator, and a settled lapse, an early end, an exit or a `migrate` away removes it ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). The list also holds runs that start in the next epoch and lapsed runs that nobody has settled. Every node and client reads the whole list, so a row must not be free. A registration alone costs only gas, so the list does not hold an operator with no run. A run costs one epoch's burn, or a deposit that the operator gets back only when a settlement ends the run ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)). A reader that knows the addresses reads their rows with `getNodesByAddress`.

##### NodeId claims

A NodeId is a 32-byte key identity: the raw Ed25519 iroh public key, or a hash of a longer future key. `addressToNodeId[address]` stores the NodeId as an operator address's claim. The registry checks no proof that the address controls the NodeId key: `msg.sender` consents to its own claim when it sends the transaction.

- **One claim per address.** Each address claims at most one `nodeId`. `registerNode` reverts `AddressAlreadyBound` when the caller already claims a different one. `bytes32(0)` is the "no claim" sentinel and is rejected.
- **Rebinding.** `bindNodeId(nodeId)` replaces the caller's claim (iroh key rotation). A new NodeId sets `nodeIdBoundEpoch` to the current epoch ([ADR 042 § NodeId bind epoch](042-participation-and-capacity-burn.md#nodeid-bind-epoch)). It reverts `AddressMigrated` for a migrated address. A call before `registerNode` records a claim without registration or participation. Only `bindNodeId` and `migrate` change a claim.
- **Several addresses can claim one NodeId.** A claim gives an address nothing that the NodeId key holder has. It gives **no traffic**: a peer dials a NodeId over iroh, and the QUIC handshake authenticates the key. It gives **no payment**: a requester pays the address that the `StreamResponse` `operator_sig` recovers to ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). It gives **no DHT admission for itself**: a STORE names a holder equal to the handshake-authenticated NodeId ([ADR 022 § STORE Flow](022-content-discovery.md#store-flow-cache-event--dht-publish)). It takes nothing from the key holder: a node treats a requester as a node only when the requester also signs as the claimant ([ADR 005 § Pull-through](005-protocol.md#pull-through)).
- **DHT admission.** The participating set is the set of NodeIds that at least one participating address claims, so a NodeId enters the DHT for the burn of one participating claimant ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)). Registry dial addresses for a NodeId are the union over the claimants that the node reads: those with a run, the seated origins and the own operator. iroh authenticates the key, so a bad address only loses the path race. The contract sets no limit on the claimants with a run, so the union has a cap of 8 addresses for each NodeId. Addresses of participating claimants come first, then those of the claimants with the earliest `boundEpoch`. Thus claims on the NodeId of a seated origin cannot make each dialer send handshakes to many junk or third-party addresses.
- **Outside the DHT, the operator address is the unique key.** Each registry row is its own candidate. A client never merges two rows that share a NodeId. A row's address is a claim until the node answers: an answer whose `operator_sig` recovers to that address confirms the row, and an answer that recovers to another address refutes it. Region and local reputation key on the operator address ([ADR 008](008-reputation.md#local-scoring)).
- **Clients bind off-chain.** A client is not registered. Its pool `owner` and voucher `signer` are Ethereum addresses, and it attests its NodeId per connection with an EIP-712 `BindNodeId` signature ([ADR 003 § Off-Chain (Ephemeral) Binding for Clients](003-payments.md#off-chain-ephemeral-binding-for-clients)).

##### Operator keys and rotation

An operator holds two keys. Each rotates through one call.

| Key | Signs or sends | Rotates with |
| --- | --- | --- |
| iroh node key (Ed25519) | The QUIC handshake: the wire identity `NodeId` | `bindNodeId(newNodeId)` from the operator address |
| Ethereum key (secp256k1, an EOA) | Every registry and pool transaction as `msg.sender`, and `operator_sig` on every `StreamResponse` | `migrate(newAddress, acceptance)` ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)) |

| State | `bindNodeId` (new iroh key) | `migrate` (new Ethereum address) |
| --- | --- | --- |
| Registration, deposit, declaration, floor | Kept | Moved to the new address |
| Participation run | Kept, with tenure | Carried, but tenure restarts in the current epoch; the new address holds no capacity in that epoch |
| NodeId and its bind epoch | New NodeId; bind epoch moves to the current epoch | Moved unchanged |
| Origin seats | Kept | Move to the new address at the next `pruneInactiveOrigin`; an `addOrigin` of the new address removes the old seat |
| Local reputation and credit-window history that peers keep for the operator (keyed by operator address, [ADR 008](008-reputation.md#local-scoring), [ADR 003 § Credit Window](003-payments.md#credit-window)) | Kept | Reset |
| DHT routing-table position | Reset (new NodeId) | Kept |
| Lanes paying the operator, pools the operator owns or signs for | Kept | Stay on the old address: the old key redeems, signs, closes and reclaims them |
| The old address | Not applicable | Barred: `migratedTo(old)` is set, and it can never register, be funded, declare, claim a NodeId or migrate again |

A Safe can hold the on-chain identity for the cold paths, and rotating its owner keys changes no address. A Safe-addressed operator cannot serve, because requesters verify `operator_sig` by EOA recovery ([ADR 024 § Unimplemented — Operator Custody While Serving](024-account-abstraction.md#unimplemented--operator-custody-while-serving)). The operator procedure is in the [operator runbook](../docs/runbook.md#rotating-operator-keys).

##### Operator-terms acceptance

`OperatorRegistry` holds `currentTermsHash`, the foundation-canonical hash of the operator terms, and enforces it at registration. `registerNode` reverts `TermsHashMismatch(provided, expected)` unless its `termsHash` equals `currentTermsHash`. The operator's own transaction carries `termsHash`, so it records the operator's assent, and a successful registration emits `TermsAccepted(nodeId, termsHash, timestamp)`. A `migrate` acceptance signs `currentTermsHash` too, and the call emits `TermsAccepted` for the new address ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)). [ADR 019 § Operator Safety Obligations](019-node-onboarding.md#operator-safety-obligations) specifies what the terms contain and what the record evidences.

The hash has two write paths, and both reject the zero sentinel (`ZeroTermsHash`): the constructor, so a deployment cannot land with terms enforcement off, and `setCurrentTermsHash(bytes32)`, `FOUNDATION_ROLE`-gated with no vote and no timelock delay. A hash has no monotonic direction to bound, so the rail is a norm in [ADR 019 § Operator Safety Obligations](019-node-onboarding.md#operator-safety-obligations). A later hash binds new registrants. The `TermsAccepted` record fixes the version a node assented to.

### Deployment Order and Initialization Dependencies

Each tier deploys on its own. Each constructor takes the addresses of contracts deployed before it.

**Governance chain**, in constructor-dependency order:

1. `Token(initialHolder)`, or `BetaToken(distributor)` on the closed beta, where the distributor is the deployer ([ADR 042 § Beta TOKEN](042-participation-and-capacity-burn.md#beta-token)). USDC is an external input.
2. `TimelockController(minDelay = 48h, proposers = [], executors = [address(0)], admin)`. Anyone may execute after the delay. `PROPOSER_ROLE` and `CANCELLER_ROLE` go to the bootstrap multisig, or to `DecdnGovernor` when the deploy runs without the bootstrap phase ([ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase)).
3. `OperatorRegistry(token, admin, k, currentTermsHash)`. It rejects a zero token, a zero admin, a zero `k` and a zero terms hash. It sets `minDeclaredMbps` to 100 and `startEpoch` to the epoch after deployment, so no charge or vote weight lands in the deployment epoch.
4. `FeeRouter(usdc, feeRecipient, admin)`. The deploy requires a fee recipient and refuses the Timelock as one.
5. `PublisherRegistry(admin)`, `ManualVettingPolicy(admin, initialVetter)` (a production deploy requires a non-zero `initialVetter`, so the network can onboard a publisher), `OriginAssignment(operatorRegistry, publisherRegistry, vettingPolicy, admin)` (a non-zero policy contract from genesis), and `ContentBlacklist(admin)`.
6. `DecdnGovernor(operatorRegistry, timelock)`, each non-zero and immutable.

**Payment chain.** `PaymentPool` is the only contract. It needs USDC, the CCTP token messenger, the governance-chain `FeeRouter` address and CCTP domain, and its immutables ([ADR 003 § Initial deployment values](003-payments.md#initial-deployment-values)). It needs no role grant, no initialization and no listing on the governance chain.

**Post-deployment initialization.** Before the system accepts traffic, the deploy, atomically:

1. Grants `EMERGENCY_ROLE` on `OriginAssignment` and `PAUSER_ROLE` on `OperatorRegistry` and `FeeRouter` to the emergency multisig. On Ethereum the deploy refuses an emergency multisig that is the deployer or holds no code. The same multisig is the immutable `pauser` of each `PaymentPool`.
2. Grants `FOUNDATION_ROLE` on every foundation-gated contract to the `FOUNDATION` address, and revokes it from the deployer.
3. Hands off governance on each `AccessControl` contract: grants `GOVERNANCE_ROLE` to the Timelock, revokes it from the deployer, then **renounces `DEFAULT_ADMIN_ROLE` to no one** as the last role operation on that contract.

`DEFAULT_ADMIN_ROLE` is the admin of every other role, so a holder could grant the whole governance surface with no vote and no delay. Renouncing it freezes the role table: `GOVERNANCE_ROLE` can no longer be granted or rotated, so governance migration is a redeploy. The roles that need rotation (`PAUSER_ROLE`, `EMERGENCY_ROLE`, `VETTER_ROLE`) are admined by `FOUNDATION_ROLE`, and `FOUNDATION_ROLE` is admined by `GOVERNANCE_ROLE`. The deploy asserts that no address holds `DEFAULT_ADMIN_ROLE`, that the deployer holds neither `GOVERNANCE_ROLE` nor `FOUNDATION_ROLE`, that each rotatable role's admin is `FOUNDATION_ROLE`, and that the router's USDC address and fee recipient are wired. Regional bodies register later, when they are constituted ([ADR 011 § Regional bodies](011-content-takedown.md#regional-bodies)).

### Cross-Contract Call Graph

```mermaid
graph LR
    SPC["PaymentPool"]
    OREG["OperatorRegistry"]
    CB["ContentBlacklist"]
    PR["PublisherRegistry"]
    OA["OriginAssignment"]
    MVP["ManualVettingPolicy"]
    FR["FeeRouter"]
    GOV["DecdnGovernor +<br/>TimelockController"]
    FND["Foundation<br/>(FOUNDATION_ROLE multisig)"]
    ERC["ERC-20 Tokens<br/>(USDC, TOKEN)"]

    SPC -->|"safeTransferFrom / safeTransfer"| ERC
    SPC -.->|"CCTP sweep (cross-chain USDC mint)"| FR
    FR -->|"safeTransferFrom (caller to fee recipient)"| ERC
    GOV -->|"participatingSince / declaredMbpsAtEpoch / totalDeclaredMbpsAtEpoch / isParticipating (vote weight)"| OREG
    GOV -->|"setFeeRecipient"| FR
    GOV -->|"scaleK / setMinDeclaredMbps"| OREG
    OA -->|"isRegistered(operator)"| OREG
    OA -->|"ownerOf(namespaceId)"| PR
    OA -->|"isVetted(publisher)"| MVP
    FND -->|"registerRegionalBody / deregisterRegionalBody"| CB
    FND -->|"setVettingPolicy / removeOrigin"| OA
    FND -->|"grantRole(VETTER_ROLE, vetter)"| MVP
    FND -->|"setCurrentTermsHash"| OREG
    OREG -->|"safeTransferFrom / safeTransfer / burn"| ERC
```

#### Complete Call Table

| Caller | Callee | Function | Authorization | Mutates Callee State |
| --- | --- | --- | --- | --- |
| PaymentPool | IERC20 (USDC) | `safeTransferFrom()`, `safeTransfer()` | Allowance / balance | Yes |
| PaymentPool | CCTP `TokenMessengerV2` (payment chain) | `depositForBurn(...)` in `sweep()` | Permissionless; fee total at least `MIN_SWEEP` | Yes |
| Any account | `MessageTransmitterV2` (governance chain) | `receiveMessage(...)`, which mints to FeeRouter | Permissionless | Yes |
| FeeRouter | IERC20 (USDC) | `safeTransfer(feeRecipient, balance)` in `forward()` | Permissionless; not paused | Yes |
| Governor (via Timelock) | FeeRouter | `setFeeRecipient(addr)` | `GOVERNANCE_ROLE`; sensitive proposal | Yes |
| Governor | OperatorRegistry | `participatingSince`, `isParticipating`, `declaredMbpsAtEpoch`, `totalDeclaredMbpsAtEpoch` (vote weight, [ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)) | Public views | No |
| Governor (via Timelock) | OperatorRegistry | `scaleK(bps, epoch)`, `setMinDeclaredMbps` | `GOVERNANCE_ROLE` | Yes |
| Governor | DecdnGovernor (self) | `setVoteCapBps(bps)`, `setAgeRampMonths(months)` | `onlyGovernance` | Yes |
| OriginAssignment | OperatorRegistry | `isRegistered(operator)`, `migratedTo(operator)` | Public views | No |
| OriginAssignment | PublisherRegistry | `ownerOf(namespaceId)` | Public view | No |
| OriginAssignment | vetting policy | `isVetted(publisher)` | Public view | No |
| Foundation | OperatorRegistry | `setCurrentTermsHash(newHash)` | `FOUNDATION_ROLE` | Yes |
| Foundation | OriginAssignment | `setVettingPolicy(policy)`, `removeOrigin(namespaceId, operator)`, `liftSuspension(namespaceId)` | `FOUNDATION_ROLE` | Yes |
| Emergency multisig | OriginAssignment | `suspendNamespace(namespaceId, noticeDigest)`, `liftSuspension(namespaceId)` | `EMERGENCY_ROLE` | Yes |
| Foundation | ContentBlacklist | `registerRegionalBody(region, body)`, `deregisterRegionalBody(region)` | `FOUNDATION_ROLE` | Yes |
| Regional body | ContentBlacklist | `addTag(region, tag, noticeDigest)`, `removeTag(region, tag)` | The body registered for `region` | Yes |
| Foundation | ManualVettingPolicy | `grantRole(VETTER_ROLE, account)` / `revokeRole(...)` | `FOUNDATION_ROLE` admins `VETTER_ROLE` | Yes |
| VETTER_ROLE holder | ManualVettingPolicy | `setVetted(publisher, vetted)`; an un-vet increments `nonces[publisher]` | `VETTER_ROLE` | Yes |
| Anyone (normally the publisher) | ManualVettingPolicy | `claimVetting(publisher, signature)` with a signed `Vetting(publisher, nonce)` approval | The EIP-712 signer holds `VETTER_ROLE` and `nonce == nonces[publisher]` | Yes |
| OperatorRegistry | IERC20 (TOKEN) | `safeTransferFrom()` (`fund`), `safeTransfer()` (`withdraw`), `burn()` (each settlement) | Allowance / registry balance | Yes |
| OperatorRegistry | `migrate` target (ERC-1271 account) | `isValidSignature(digest, acceptance)` through `SignatureChecker`, when the new address holds code | Public view | No |

No contract calls governance functions on another deCDN contract. `ContentBlacklist`, `PublisherRegistry` and `ManualVettingPolicy` make no external calls.

**Reentrancy.** Every state-mutating function that makes an external call is `nonReentrant` and follows checks-effects-interactions. `redeemMany` commits every entry's effects before its one operator transfer, and `sweep` resets `unsweptFees` before its CCTP call. The payment token is USDC, a plain ERC-20 with no fee-on-transfer, rebase or transfer hook. TOKEN has no transfer hook. Contracts that make no external call and hold no funds carry no `ReentrancyGuard`.

#### Off-Chain Read API (Client / Node Bootstrap)

Off-chain components need a stable set of views for cold-start peer discovery and live state inspection. Enumerable state carries a `count()` plus a paged `getter(offset, limit)` pair, so a consumer rebuilds a list from chain state rather than replaying event logs. Pages clamp to the backing length.

| Caller | Callee | Function | Used by | Reference |
| --- | --- | --- | --- | --- |
| Off-chain client/node | OperatorRegistry | `getParticipatingNodeCount()`, `getParticipatingNodes(offset, limit) returns (NodeInfo[] page, bool[] active, uint64[] since, uint64[] boundEpoch)` | Cold-start peer discovery. `active[i]` is `isActive` (participates in the current epoch), which the raw `NodeInfo.active` registration flag is not: a lapsed operator, or one whose run starts in the next epoch, has `NodeInfo.active == true` and `active[i] == false`. An origin with no run is not in the list. `since[i]` is `participatingSince`, `boundEpoch[i]` is `nodeIdBoundEpoch` | [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), [ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model), [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) |
| Off-chain node | OperatorRegistry | `isParticipating(operator, epoch)`, `participatingSince(operator)`, `nodeIdBoundEpoch(operator)` | DHT admission at each epoch boundary, and the node's own admission policy | [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale), [ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates) |
| Off-chain operator CLI | OperatorRegistry | `projectedDeposit`, `k`, `currentRate`, `effectiveMbps`, `declaredMbps`, `floorMbps`, `depositOf`, `currentTermsHash` | Deposit sizing and status, and the operator-terms check | [ADR 042](042-participation-and-capacity-burn.md#the-deposit) |
| Off-chain client/node | OperatorRegistry | `nodeIdOf(operator) returns (bytes32 nodeId, bool active)`, `isActive(operator)`, `isRegistered(operator)` | One-call claim and activity lookup; participation; registration (an origin is registered, and participation is optional for it) | [§ NodeId claims](#nodeid-claims), [ADR 042 § Origins](042-participation-and-capacity-burn.md#origins) |
| Off-chain client/node | OperatorRegistry | `getNodesByAddress(operators) returns (NodeInfo[] nodes, uint64[] boundEpoch)` | The rows of the seated origins. A node also reads the row of its own operator, because the paged list holds only operators with a run. The answer is in input order, and an unknown address reads as the zero record | [ADR 012 § Origin fallback](012-client.md#origin-fallback), [ADR 019 § Step 3.2](019-node-onboarding.md#step-32--build-initial-node-view-from-on-chain-registry) |
| Off-chain node | OperatorRegistry | `getNodeByAddress(operator)` | A node reads its own `regionHint` at each notice-list poll | [ADR 011 § Followed regions](011-content-takedown.md#followed-regions) |
| Off-chain client/node | OriginAssignment | `isAuthorizedOrigin(namespaceId, operator)`, `getOrigins(namespaceId)`, `assignedNamespaceCount()`, `assignedOrigins(offset, limit) returns (uint256[] namespaceIds, address[][] origins)` | Origin checks and enumeration; `getOrigins(0)` is empty | [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale) |
| Off-chain client/node | ContentBlacklist | `tagCount(region)`, `tags(region, offset, limit)`, `isTagged(region, tag)`, `regionalBodyOf(region)`, `regionOfBody(body)`, `mutationCount()`, `getMutations(from, limit)` | Snapshot each followed region's tag set, then follow the mutation ledger | [ADR 011 § Enumerating the deny-set](011-content-takedown.md#enumerating-the-deny-set), [ADR 011 § Following the mutation ledger](011-content-takedown.md#following-the-mutation-ledger) |
| Off-chain owner / client / node | PaymentPool | `ownerPoolNonce(owner)`, `getPools(owner, offset, limit)`, `getPool(poolId)`, `getPoolsByIds(poolIds)`, `getAuthorization(poolId, signer)`, `getAuthorizations(poolIds, signers)`, `getWatermark(poolId, signer, provider)`, `getWatermarks(poolIds, signers, providers)`, `isIssuer(poolId, issuer)`, `getIssuers(poolIds, issuers)` | Admission reads, batched; an unknown id reads as a zero record. Pre-submit lane reads for the redeemer. A node reads the paid amount of a lane that it has no record of, and a payer reads it after a rejection that the node does not prove. Owner pool recovery from its nonce sequence. A client reads its own `getAuthorization` after a `NotFound` to tell a spent or expired registration from a miss | [ADR 003 § PaymentPool](003-payments.md#paymentpool) |

The registry is a cold-start seed list, not a liveness oracle. Clients rank and filter peers off-chain after bootstrap ([ADR 012 § Bootstrap](012-client.md#bootstrap-procedure)).

### Fund Flow Diagrams

#### USDC Flow (Payments)

```mermaid
flowchart TD
    subgraph PCH["Payment chain"]
        Client["Client (USDC holder)"]
        PC["PaymentPool<br/>(deposits + unswept protocol share)"]
    end
    subgraph GCH["Governance chain"]
        FR["FeeRouter<br/>(swept fee until the next forward)"]
        FeeRecipient["Fee recipient"]
    end
    Provider["Provider (node operator EOA)"]

    Client -->|"openPool() / topUp()<br/>deposit USDC (one pool)"| PC
    PC -->|"redeemMany(): operatorBps same-tx"| Provider
    PC -->|"reclaim(): unspent remainder"| Client
    PC -->|"sweep(): CCTP burn, then mint<br/>(whole fee total)"| FR
    FR -->|"forward(): whole balance"| FeeRecipient
```

The fee split is in [ADR 026 § Fee split](026-tokenomics.md#fee-split).

#### TOKEN Flow (Deposit and Burn)

```mermaid
flowchart TD
    Funder["Operator or any wallet"]
    Operator["Node Operator"]
    OREG["OperatorRegistry<br/>(TOKEN deposits)"]
    Burn["Burned (supply falls)"]

    Funder -->|"fund(operator, amount)"| OREG
    OREG -->|"withdraw(amount, to): settles first"| Operator
    OREG -->|"settlement: d × rate per participating epoch"| Burn
```

`fund`, `withdraw`, `rejoin` and `deregisterNode` are never paused, so a pause never holds an operator's deposit.

#### Contracts Holding Funds Summary

| Contract | Token | Source | Release Condition |
| --- | --- | --- | --- |
| PaymentPool (payment chain) | USDC | Owner pool deposits plus the unswept protocol share (`unsweptFees`) | `redeemMany()` (operator share), `sweep()` (protocol share), `reclaim()` |
| FeeRouter | USDC (received and not yet forwarded) | CCTP mints of sweeps | `forward()` to the fee recipient |
| OperatorRegistry | TOKEN | `fund(operator, amount)` from any caller | `withdraw(amount, to)` by the operator after settlement; each settlement burns the charge |

`PublisherRegistry` and `OriginAssignment` hold no funds.

### Access Control Matrix

All role-based access uses OpenZeppelin `AccessControl`. The deploy renounces `DEFAULT_ADMIN_ROLE` to no one, so the role table freezes ([§ Deployment Order and Initialization Dependencies](#deployment-order-and-initialization-dependencies)). After the freeze no one can grant `GOVERNANCE_ROLE` again, so each contract reverts `renounceRole(GOVERNANCE_ROLE, …)` (`GovernedAccessControl`), and no proposal can leave a contract without governance. A holder can renounce every other role. `FOUNDATION_ROLE` is declared once in `GovernedAccessControl` and admined by `GOVERNANCE_ROLE`, so replacing the foundation is a sensitive proposal.

#### Additive contract surface

New top-level contracts integrate with the launch set through standard `AccessControl` role grants through the governance path, without changes, state migration or redeploy of the existing contracts. The launch-time interface surface of `PaymentPool`, `FeeRouter` and `OperatorRegistry` is stable for cross-contract integration from the launch deployment onward. `openPool` is permissionless, and no contract is locked to a set of integrators. Future surfaces deploy as additive top-level contracts. Tunable parameters carry the system from launch to steady state, so no contract migration is planned.

#### Role Assignments

| Role | Contract | Authorized Functions | Holder |
| --- | --- | --- | --- |
| `DEFAULT_ADMIN_ROLE` | All `AccessControl` contracts | Admin of every other role | The deployer, transiently; then **no holder** |
| `GOVERNANCE_ROLE` | FeeRouter, OperatorRegistry, and every `AccessControl` contract | `setFeeRecipient` (FeeRouter); `scaleK`, `setMinDeclaredMbps` (OperatorRegistry); admin of `FOUNDATION_ROLE` | The `TimelockController` |
| `FOUNDATION_ROLE` | OriginAssignment, ManualVettingPolicy, ContentBlacklist, OperatorRegistry, FeeRouter | `setVettingPolicy`, `removeOrigin`, `liftSuspension` (OriginAssignment); `registerRegionalBody`, `deregisterRegionalBody` (ContentBlacklist); `setCurrentTermsHash` (OperatorRegistry); admin of `EMERGENCY_ROLE`, `VETTER_ROLE` and `PAUSER_ROLE` | The legal representative's multisig ([ADR 009 § Foundation](009-governance.md#foundation)) |
| `EMERGENCY_ROLE` | OriginAssignment | `suspendNamespace()` (14-day term, once per namespace), `liftSuspension()` | The emergency multisig; no sunset ([ADR 009 § Emergency Multisig](009-governance.md#emergency-multisig)) |
| `PAUSER_ROLE` | OperatorRegistry, FeeRouter | `pause()`, `unpause()`; `pause()` reverts after each contract's `pauseDeadline` | The emergency multisig |
| (immutable `pauser`) | PaymentPool | `pause()` (blocks `openPool` and `topUp` only) | The emergency multisig address; no admin; sunsets after 365 days |
| `VETTER_ROLE` | ManualVettingPolicy | `setVetted(publisher, bool)`; signs the `Vetting` approvals `claimVetting` accepts | `initialVetter`, then as the foundation appoints |
| `PROPOSER_ROLE` | TimelockController | `schedule()`, `scheduleBatch()` | The bootstrap multisig, then `DecdnGovernor` after the transition ([ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase)) |
| `CANCELLER_ROLE` | TimelockController | `cancel()` | The bootstrap multisig, then `DecdnGovernor` and the canceller multisig ([ADR 009 § Canceller](009-governance.md#canceller)) |
| Regional body (registration, not a role) | ContentBlacklist | `addTag`, `removeTag` for its one region | Per-jurisdiction multisig, when registered |

The emergency multisig cannot move funds, change parameters or grant roles ([ADR 009 § Emergency Multisig](009-governance.md#emergency-multisig)).

## Consequences

### Positive

- Single reference document for all contract interactions, reducing audit scope ambiguity.
- An explicit deployment order prevents initialization-order bugs.
- The access control matrix makes privilege escalation paths visible and auditable.
- The contract surface is small: `PaymentPool` is the only payment-chain contract and has no governance; `FeeRouter` pays the fee recipient with no claim machinery; `OperatorRegistry` holds the deposits and burns the capacity charge; there is no emissions contract and no insurance reserve.

### Negative

- This ADR must stay in sync with the ADRs that specify each contract.
- It does not cover off-chain interaction patterns (voucher exchange, discovery opens, DHT discovery).
- Two contracts custody funds: `OperatorRegistry` (TOKEN deposits) on the governance chain and `PaymentPool` (USDC deposits and the unswept protocol share) on each payment chain. `FeeRouter` holds the service fee between a receive and the next `forward()`. The audit covers value flow across the whole surface and across the CCTP sweep.
- Each payment chain adds one `PaymentPool` deployment with its own immutables and its own censorship-window assumption.

## References

- [ADR 003: Payment Model](003-payments.md#adr-003-payment-model): `PaymentPool`, the sweep
- [ADR 009: Governance Model](009-governance.md#adr-009-governance-model): bound rationale, Governor phases, emergency multisig
- [ADR 002: Content Addressing](002-content-addressing.md#adr-002-content-addressing): `PublisherRegistry`, namespaces
- [ADR 011: Content Takedown and Origin Assignment](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment): `ContentBlacklist`, `OriginAssignment`, namespace suspension
- [ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics): fee split, TOKEN supply, governance
- [ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn): the deposit, the burn, participation, `k` and the floor
- [OpenZeppelin Contracts](https://docs.openzeppelin.com/contracts/): base contract framework
