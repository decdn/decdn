# ADR 016: Smart Contract Interaction Model

**Date:** 2026-05-27
**Status:** Draft

## Context

The deCDN deploys multiple interacting smart contracts with cross-contract calls, role-based access control, and funds custody. Individual contracts are specified across [ADR 003](003-payments.md#adr-003-payment-model), [ADR 009](009-governance.md#adr-009-governance-model), [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), and [ADR 026](026-tokenomics.md#adr-026-tokenomics). However, no single document maps the full interaction surface: who calls whom, which contracts hold funds, who is authorized to do what, and where reentrancy risks exist.

This ADR consolidates that analysis into a single reference for security audits and implementation. It does not introduce new functionality — it systematizes what other ADRs already specify.

> **[ADR 026](026-tokenomics.md#adr-026-tokenomics) and [ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn) drivers.** `FeeRouter` is the governance-chain receiver of payment-chain sweeps. It pays the service fee to the fee recipient. `OperatorRegistry` binds NodeIds to operators and holds each operator's TOKEN deposit, from which it burns the per-epoch capacity charge. Read both first for the economic model. This ADR is the integration view.

## Decision

### Deployment Tiers

The contracts run on two kinds of chain.

- **Governance chain.** Ethereum L1. It holds TOKEN, the operator deposits, governance and the fee recipient.
- **Payment chain.** Any EVM chain with native 6-decimal USDC and Circle CCTP V2 with hooks. It holds only `PaymentPool` and USDC. Many payment chains run at the same time.

| Chain | Contracts |
| --- | --- |
| Governance chain | `Token` (or `BetaToken` on the closed beta), `OperatorRegistry`, `Ed25519Verifier`, `ContentBlacklist`, `OriginAssignment`, `PublisherRegistry`, vetting policies, `DecdnGovernor`, `TimelockController`, `FeeRouter`, `CctpSweepReceiver` |
| Payment chain | `PaymentPool` |

Two interfaces cross between the tiers. Both ride in one message.

1. **The sweep.** A bridge message from a payment chain to the governance chain. It carries the protocol share (USDC), which is the service fee.
2. **The bytes feed.** The served-bytes records `(operator, bytes, amount)` in the sweep's payload, one per operator in the batch. It is the only cross-chain bytes path. An operator's direct `deposit` on the governance chain is the other bytes path, and it credits only that operator.

`PaymentPool.sweep(operators[])` sends one sweep for up to `MAX_SWEEP_BATCH` (32) operators. A bridge adapter on the governance chain receives it and calls `FeeRouter.depositSweep(sourceDomain, pool, operator, bytes, amount)` once per operator, with that operator's part of the USDC that arrived ([§ Bridge adapters](#bridge-adapters)). The protocol share is the part of each redemption that is not paid to the operator on the payment chain.

**The payment path is immutable.** Each link is a constructor immutable: `PaymentPool.sweepRecipient` → `CctpSweepReceiver.feeRouter` → `FeeRouter` → `FeeRouter.operatorRegistry` (`OperatorRegistry`). No setter re-points any link, so governance cannot divert the sweep or change the participation source of the vote credit. Governance sets only which pools earn vote credit ([§ Bridge adapters](#bridge-adapters)). A changed link is a redeploy. `DeployProtocol`'s `_assertNoBackDoors` checks the governance-chain links and the fee recipient ([§ Deployment Order and Initialization Dependencies](#deployment-order-and-initialization-dependencies)). `DeployPaymentPool` takes the receiver address as an input.

#### Bridge adapters

`FeeRouter` knows no bridge protocol. It keys a sweep by its adapter and by the source-chain domain the adapter reports, which is the CCTP domain for `CctpSweepReceiver`. It has two deposit entry points. Each pulls USDC from the caller and pays it to the fee recipient. The credit is priced on the USDC paid ([§ Contract: FeeRouter](#contract-feerouter)).

- **`depositSweep(sourceDomain, pool, operator, bytes, amount)`** is the bridge path. It credits `operator` only if `pool` on `sourceDomain` is a known pool of the caller. Any party may call it.
- **`deposit(bytes, amount)`** is the direct path. It credits only the caller.

**Known pools.** A known pool is a `PaymentPool` deployment, identified by its contract address. It is the bridge message's sender. It is not a pool that `openPool` creates inside a deployment ([ADR 003](003-payments.md#adr-003-payment-model)). `FeeRouter` keeps the known pools per adapter and source domain. Governance adds or removes one with `setKnownPool(adapter, sourceDomain, pool, known)`, an ordinary proposal. A sweep from any other `PaymentPool` deployment, or through any other adapter, pays the fee recipient and earns no credit. A `PaymentPool` deployment accrues bytes only to the operator that redeems. So no party can credit an operator with bytes that the operator did not redeem or deposit itself. Without the list, any party could fill the room of operators that do not vote. That raises the quorum and can block every vote ([ADR 036 § Third-party credit](036-served-bytes-voting-weight.md#third-party-credit)).

A bridge adapter is a stateless governance-chain contract with no roles. It speaks one bridge's receive interface, measures the USDC that arrived, and calls `depositSweep` for each operator in the batch, with the source domain and the sender of the bridge message. The reference deployment has one adapter, `CctpSweepReceiver`, for CCTP V2. Each `PaymentPool` deployment names its adapter and bridge as immutables.

**Batch payload.** The sweep payload is `abi.encode(SweepShare[])`. Each `SweepShare` is `(address operator, uint256 servedBytes, uint256 amount)`, in `sweep` input order. `amount` is the operator's pending USDC on the payment chain. The adapter splits the USDC that arrived, `U`, pro rata to the entry amounts: entry `i` gets `U × amount_i / Σ amount`, rounded down. The last entry gets the remainder, so the deposits sum to `U`. A bridge fee therefore comes out of every share alike. The adapter skips an entry whose part is 0, because `depositSweep` rejects a zero amount and one dust entry must not block the message. The adapter rejects an empty payload, a payload longer than `MAX_SWEEP_BATCH`, and a payload whose amounts sum to 0.

**Batch limit.** `MAX_SWEEP_BATCH` is 32. A full batch's CCTP burn body is 3364 bytes. The deployed `MessageTransmitterV2` on Ethereum and on Arbitrum Sepolia accepts a body of at most 8192 bytes (`maxMessageBodySize`). The governance-chain receive costs about 93k gas per operator with the real `FeeRouter` and cold storage, so a full batch adds about 3M gas to the CCTP receive. That is a small fraction of an Ethereum block.

To add a bridge, deploy a new adapter on the governance chain and a `PaymentPool` variant for that bridge on the payment chain. `FeeRouter` does not change. An ordinary proposal then lists the `PaymentPool` deployment for its adapter with `setKnownPool`. A sweep from the deployment earns no credit before that. A new `PaymentPool` deployment on an existing bridge needs the same listing. A pool that `openPool` creates in a listed deployment needs none. Every `PaymentPool` variant shares one base and one external interface (`openPool`, `topUp`, `setIssuer`, `revokeIssuer`, `redeemMany`, `pending`, `sweep`, `closePool`, `reclaim`). Only the bridge call inside `sweep` differs.

A chain becomes a payment chain when it meets the rule in [the admission appendix](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission). No per-chain list lives in this ADR.

The payment side has no governance. Every `PaymentPool` parameter is a constructor argument and is immutable. A `PaymentPool` reads no `OperatorRegistry` state. Governance reaches payment chains only through the fee recipient and the bytes weight on the governance-chain `FeeRouter` ([§ Tunable Economics](#tunable-economics)).

### Contract Inventory

deCDN contracts use audited [OpenZeppelin Contracts](https://docs.openzeppelin.com/contracts/) components where applicable, to minimize custom security-critical code. The `OZ Base Contracts` column below records what each contract inherits. `Ed25519Verifier` is the one exception in this table: it is a stateless `view` verifier that holds no storage, no funds, and no roles, so no OZ base contract applies. The full surface ships in a single audit pass. The economic parameters are governance-tunable from day one (see [§ Tunable Economics](#tunable-economics) below).

| Contract | Deploys on | ADR | Holds Funds | Token Types | OZ Base Contracts |
| --- | --- | --- | --- | --- | --- |
| TOKEN (ERC-20) | Governance chain | [026](026-tokenomics.md#adr-026-tokenomics) | No (fungible token) | — | `ERC20`, `ERC20Burnable`, `ERC20Permit` (1,000,000,000 minted once to `initialHolder` in the constructor per [ADR 026 § Supply and distribution](026-tokenomics.md#supply-and-distribution); no mint after construction, so supply only falls. `OperatorRegistry` burns what it charges with `burn`. `ERC20Votes` is omitted because Governor vote weight comes from `FeeRouter` epoch accounting per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight)) |
| BetaToken | Governance chain (closed beta only) | [042](042-participation-and-capacity-burn.md#beta-token) | No (fungible token) | None | `ERC20`, `ERC20Burnable` (the closed-beta TOKEN, with no value. Mints 1,000,000,000 once to the `distributor`. A transfer passes only from the distributor to a listed operator, from a listed operator to the registry, or from the registry to a listed operator; burns pass; any other transfer reverts `TransferNotAllowed`. The distributor lists operators with `setListed` and names the registry once with `setRegistry`) |
| OperatorRegistry | Governance chain | [003](003-payments.md#node-registry), [042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn) | Yes | TOKEN | `AccessControl` (via `GovernedAccessControl`), `ReentrancyGuard`, `Pausable` (via `SunsettingPausable`) (binds NodeIds to operators (`registerNode`, `bindNodeId`, `reclaimNodeId`, `migrate`) and holds each operator's TOKEN deposit (`fund`, `withdraw`, `rejoin`). Burns `d × k × totalSupply / 1e18` per participating operator per epoch, with `d = max(declaredMbps, floor)`, through a lazy rate index ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)). Exposes `isRegistered`, `isParticipating(op, e)`, `isActive`, `participatingSince`, `declaredMbpsAtEpoch(op, e)` and `nodeIdBoundEpoch`. Takes its token in the constructor, so `Token` and `BetaToken` share its bytecode. Links `DeclaredMbpsHistoryLib` for the per-epoch history of `d`) |
| PaymentPool | Payment chain | [003](003-payments.md#adr-003-payment-model) | Yes | USDC | `ReentrancyGuard`, `EIP712`, `SunsettingPausable` with an immutable `pauser` (USDC-only; the USDC address is fixed at deployment; one funded pool backs many capped signers to many nodes; no registry read, no governance, no roles; `redeemMany` pays `operatorBps` to the operator and accrues the protocol share in `pending`; `sweep(operators[])` sends a batch of up to 32 shares over CCTP to `CctpSweepReceiver` in one transfer) |
| FeeRouter | Governance chain | [026](026-tokenomics.md#fee-split), [036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) | No (USDC moves from the caller straight to the fee recipient) | USDC | `AccessControl` (via `GovernedAccessControl`), `ReentrancyGuard`, `Pausable` (via `SunsettingPausable`) (`depositSweep`, the bridge path, and `deposit`, the direct path, each move the whole amount from the caller to `feeRecipient` with one `safeTransferFrom` and keep the served-bytes ledger. `depositSweep` credits weight only from a known pool of the caller; `deposit` credits only the caller; `setKnownPool` sets the known pools. Each credits weight only while `OperatorRegistry.isParticipating(operator, epoch)` and clamps it to `declaredMbpsAtEpoch(operator, epoch) × epochLength × 125 000` bytes. `operatorRegistry` is immutable) |
| CctpSweepReceiver | Governance chain | [016](#bridge-adapters) | Yes (within the receive transaction only) | USDC | `ReentrancyGuard` (stateless CCTP V2 adapter: `receiveSweep(message, attestation)` receives one sweep and calls `FeeRouter.depositSweep` once per operator in it; no roles, no setters) |
| ContentBlacklist | Governance chain | [011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) | No | — | `AccessControl` (no `ReentrancyGuard`: no external calls, no funds; not `Pausable`. Regional notice lists of one-way tags: `addTag` / `removeTag` by the region's registered body, `registerRegionalBody` / `deregisterRegionalBody` by governance, the enumeration views `tagCount` / `tags` / `isTagged` for the node snapshot, and the append-only mutation ledger views `mutationCount` / `getMutations` that a node polls by `eth_call`; see [ADR 011 § Regional notice lists](011-content-takedown.md#regional-notice-lists)) |
| PublisherRegistry | Governance chain | [002](002-content-addressing.md#adr-002-content-addressing) | No | — | `AccessControl` (no `ReentrancyGuard`: the contract makes no external calls and holds no funds, so a reentrancy guard would be dead weight — every function is pure storage bookkeeping) |
| OriginAssignment | Governance chain | [011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) | No | — | `AccessControl`, `ReentrancyGuard` (delegates the vetting decision to a swappable `IVettingPolicy` set via `setVettingPolicy`; `addOrigin` reads `vettingPolicy.isVetted(msg.sender)` and `OperatorRegistry.isRegistered(operator)`, so an origin with no deposit can be seated ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins))) |
| ManualVettingPolicy | Governance chain | [011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) | No | — | `AccessControl`, `EIP712` (the genesis `IVettingPolicy`: a `VETTER_ROLE` holder approves publishers via `setVetted` or a signed `Vetting` approval the publisher submits with `claimVetting`; `VETTER_ROLE`'s admin is `GOVERNANCE_ROLE`, so governance moves *who* vets without a contract swap. Alternative policies such as `OpenVettingPolicy` (testnet-only) implement the same one-function seam and are installed by `OriginAssignment.setVettingPolicy`. No `ReentrancyGuard`: pure storage bookkeeping, no external calls) |
| Ed25519Verifier | Governance chain | [003](003-payments.md#nodeid-ownership-verification), [019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) | No | — | None — a stateless `view` verifier behind the frozen `IEd25519Verifier` interface. It holds no storage, no funds, and no roles, so no OZ base contract applies. It performs the RFC 8032 PureEdDSA check that `OperatorRegistry` runs on the NodeId ownership proof in `registerNode`, `bindNodeId`, and `reclaimNodeId`. The contract delegates the core group check to the audited Smoo.th Crypto Lib EIP-6565 routine and adds the public-key decompression plus the strict guards — reject small-order points, non-canonical `y`, off-curve keys. [ADR 003 § On-chain verification](003-payments.md#on-chain-verification) covers why parity with `ed25519-dalek::verify_strict` is the security bar |
| DecdnGovernor | Governance chain | [009](009-governance.md#adr-009-governance-model), [036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) | No | — | OZ `Governor` + `GovernorCountingSimple`, with its own Timelock plumbing and a custom served-bytes vote source. Constructor `(feeRouter, operatorRegistry, timelock)`, all immutable. It reads `FeeRouter.bytesPerEpoch` per epoch, capped at `OperatorRegistry.declaredMbpsAtEpoch(operator, e) × epochLength × 125 000`, `FeeRouter.totalBytesInWindow` for the share cap and quorum, and `OperatorRegistry.participatingSince(operator)` for the tenure ramp per [ADR 036 § Formula](036-served-bytes-voting-weight.md#formula). OZ's `GovernorVotes` / `GovernorVotesQuorumFraction` are not used. Fixed defaults: timestamp clock, 1-day voting delay, 7-day vote, 0.1% proposal threshold, 4% quorum, 10% per-operator voting cap (launch value, decrease-only). `propose` classifies a proposal as sensitive from its calls; a sensitive proposal needs `for ≥ 2/3 × (for + against + abstain)`, votes for of at least 20% of the window's credited bytes, and a Timelock delay of at least 7 days ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)). `relay` reverts `RelayDisabled`, and the Governor has no Timelock setter. EIP-712 delegation per Governor Bravo moves only the vote-casting right ([ADR 026 § Governance](026-tokenomics.md#governance)). |
| TimelockController | Governance chain | [009](009-governance.md#adr-009-governance-model) | No (the deploy refuses it as the fee recipient) | — | OZ `TimelockController` (no custom code; 48h minimum delay; holds `GOVERNANCE_ROLE` on every contract above. `DEFAULT_ADMIN_ROLE` is renounced to no one at deploy end, so no master admin key survives; see [§ Access Control Matrix](#access-control-matrix). After the bootstrap transition, the canceller multisig holds its `CANCELLER_ROLE` beside the Governor ([ADR 009 § Canceller](009-governance.md#canceller))) |

#### Contract Architecture (classDiagram)

The diagram below shows the full contract surface and its primary call relationships. `PaymentPool` lives on a payment chain; every other contract lives on the governance chain. `FeeRouter` is the canonical served-bytes accountant. `Governor` reads its per-epoch bytes and window totals as the voting-weight basis per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight), and reads `participatingSince` and `declaredMbpsAtEpoch` from `OperatorRegistry` for the tenure ramp and the per-epoch clamp. There is no separate emissions contract.

```mermaid
classDiagram
    class PaymentPool {
        +openPool(deposit)
        +topUp(poolId, amount) : any caller
        +setIssuer(poolId, issuer)
        +revokeIssuer(poolId, issuer)
        +redeemMany(batches) : voucher + optional chain preimage
        +sweep(operators)
        +closePool(poolId)
        +reclaim(poolId)
        immutables : usdc, tokenMessenger, sweepRecipient, sweepDomain, disputeWindow, operatorBps, minDeposit, pauser
    }
    class CctpSweepReceiver {
        +receiveSweep(message, attestation)
    }
    class FeeRouter {
        +deposit(bytes, amount)
        +depositSweep(sourceDomain, pool, operator, bytes, amount)
        +isKnownPool(adapter, sourceDomain, pool)
        +bytesPerEpoch(op, epoch)
        +totalBytesPerEpoch(epoch)
        +bytesInWindow(op, endEpoch, N)
        +totalBytesInWindow(endEpoch, N)
        +windowEpochs()
        +setWindowEpochs(n)
        +setDeliveryFloor(n)
        +setFeeRecipient(addr)
        +setKnownPool(adapter, sourceDomain, pool, known)
        immutables : usdc, operatorRegistry, epochLength
    }
    class OperatorRegistry {
        +fund(operator, amount) : any caller
        +withdraw(amount, to)
        +rejoin()
        +declareMbps(mbps)
        +registerNode(nodeId, ...)
        +migrate(newAddress, acceptance)
        +scaleK(bps, epoch)
        +isParticipating(op, epoch)
        +participatingSince(op)
        +declaredMbpsAtEpoch(op, epoch)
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

    PaymentPool ..> CctpSweepReceiver : CCTP sweep (cross-chain: USDC + bytes feed)
    CctpSweepReceiver ..> FeeRouter : depositSweep(sourceDomain, pool, operator, bytes, amount)
    FeeRouter ..> OperatorRegistry : isParticipating / declaredMbpsAtEpoch
    FeeRouter ..> FeeRecipient : whole deposit USDC (same call)
    OperatorRegistry ..> Token : transferFrom / transfer / burn
    Governor ..> FeeRouter : bytesPerEpoch / totalBytesInWindow (voting weight)
    Governor ..> OperatorRegistry : participatingSince / declaredMbpsAtEpoch
```

The fee split of each redemption is specified in [ADR 026 § Fee split](026-tokenomics.md#fee-split). The pool pays `operatorBps` to the operator at redemption, and `FeeRouter` pays the swept rest to the fee recipient in the receive transaction. The tunable parameters are in [§ Tunable Economics](#tunable-economics) below.

#### Tunable Economics

Every tunable parameter is a governance-chain parameter under `GOVERNANCE_ROLE` (the `TimelockController`). Each setter checks its bounds in the contract, whoever calls it. Governance cannot move a bound. A payment chain has no tunable parameter.

| Parameter | Contract (setter) | Launch value | Bounds |
| --- | --- | --- | --- |
| `k` | `OperatorRegistry` (`scaleK(bps, epoch)`) | `LAUNCH_K` (deploy input, 18 decimals) | Above 0. Relative and epoch-bound: `epoch` must be the current epoch, and the result must be 50% to 120% of `k` at the start of that epoch. Applies from the next epoch. No fixed range ([ADR 042 § k](042-participation-and-capacity-burn.md#k)) |
| `minDeclaredMbps` | `OperatorRegistry` (`setMinDeclaredMbps`) | 100 Mbps | [100, 1000] Mbps. A raise reaches only operators that join after it ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)) |
| `multiaddrUpdateCooldown` | `OperatorRegistry` (`setMultiaddrUpdateCooldown`) | 0 | [0, 1 day] |
| `maxMultiaddrSize` | `OperatorRegistry` (`setMaxMultiaddrSize`) | 1024 bytes | [64, 1024] bytes |
| `currentTermsHash` | `OperatorRegistry` (`setCurrentTermsHash`) | Deploy input | Any non-zero `bytes32` ([§ Operator-terms acceptance](#operator-terms-acceptance)) |
| `feeRecipient` | `FeeRouter` (`setFeeRecipient`) | `FEE_RECIPIENT` (deploy input) | Non-zero. Never the Timelock. A sensitive proposal ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)) |
| `deliveryFloor` | `FeeRouter` (`setDeliveryFloor`) | 1 | [1, 1000] USDC base units per MiB of weight credit |
| Known pools | `FeeRouter` (`setKnownPool`) | None | Any non-zero adapter and pool, per CCTP source domain. An ordinary proposal ([§ Bridge adapters](#bridge-adapters)) |
| `windowEpochs` | `FeeRouter` (`setWindowEpochs`) | 13 | [4, 26] ([ADR 036 § Governable parameters](036-served-bytes-voting-weight.md#governable-parameters-with-safety-bounds)) |
| `voteCapBps` | `DecdnGovernor` (`setVoteCapBps`) | 1000 (10%) | [100, 1000], decrease-only |
| `ageRampMonths` | `DecdnGovernor` (`setAgeRampMonths`) | 6 | [1, 24] |
| `operatorBps` | `PaymentPool` (none) | 9000 in the reference deployment | Immutable per pool |

**Operator share.** The operator receives `operatorBps` of each redemption on the payment chain, in the redemption transaction. The reference deployment sets 9000, so the operator keeps 90% and the fee recipient receives 10%. `operatorBps` is an immutable of each pool, so governance cannot lower it.

**The vote credit is priced on the whole deposit.** `FeeRouter` pays every deposit to the fee recipient, so each credited MiB costs at least `deliveryFloor` USDC base units paid to the fee recipient. An operator's direct deposit can always restore its own weight ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)).

`PaymentPool` has no tunable. Its `minDeposit` (dormant at 0, see [ADR 003 § Minimum deposit](003-payments.md#minimum-deposit)) is an immutable.

#### Contract: FeeRouter

```solidity
interface IFeeRouter {
    // Both deposit paths move `amount` USDC from `msg.sender` to
    // `feeRecipient` in one `safeTransferFrom` and credit `bytes` to the
    // operator. The router holds no USDC. The checks:
    //   1. Eligible source: `depositSweep` credits only if
    //      `isKnownPool(msg.sender, sourceDomain, pool)`. Otherwise the
    //      credit is 0, and the USDC still goes to the fee recipient.
    //      `deposit` credits only `msg.sender`.
    //   2. Participating at arrival: the weight credit goes to the
    //      operator only if `operatorRegistry.isParticipating(operator,
    //      epoch)`. Otherwise the credit is 0. The USDC still goes to the
    //      fee recipient.
    //   3. USDC-backed credit: `credit = min(bytes, amount * 1 MiB /
    //      deliveryFloor)`.
    //   4. Capacity clamp: the credit cannot exceed `operatorRegistry.
    //      declaredMbpsAtEpoch(operator, epoch) * epochLength * 125_000`
    //      minus what `bytesPerEpoch[operator][epoch]` already holds. The
    //      clamp binds the operator counter and the network total alike.
    //   5. Arrival-epoch stamping: the credit is written to
    //      `epoch = uint64(block.timestamp / epochLength)`, so a late
    //      sweep never changes a closed epoch.
    // Reverts on a zero operator, a zero amount, or while paused.
    function depositSweep(
        uint32 sourceDomain,
        address pool,
        address operator,
        uint256 bytes,
        uint256 amount
    ) external;

    // The direct path: the operator is `msg.sender`.
    function deposit(uint256 bytes, uint256 amount) external;

    // The pools whose sweeps earn credit, per receiving adapter and CCTP
    // source domain. `setKnownPool` rejects a zero adapter or pool and
    // emits `KnownPoolSet`. An ordinary proposal sets it.
    function isKnownPool(address adapter, uint32 sourceDomain, address pool) external view returns (bool);
    function setKnownPool(address adapter, uint32 sourceDomain, address pool, bool known) external;

    // Per-operator, per-epoch served bytes — written by
    // both deposit paths. The governance vote-weight source per ADR 036:
    // DecdnGovernor sums this counter over the trailing `windowEpochs`
    // epochs via `bytesInWindow` to derive an operator's served-bytes
    // weight. Also used off-chain for dashboards.
    function bytesPerEpoch(address operator, uint64 epoch) external view returns (uint256);

    // Global per-epoch served bytes — written by
    // both deposit paths alongside `bytesPerEpoch`. Used by DecdnGovernor
    // via `totalBytesInWindow` for the bytes-weighted total in the
    // per-operator vote cap, quorum, and proposal-threshold checks per
    // ADR 036.
    function totalBytesPerEpoch(uint64 epoch) external view returns (uint256);

    // Trailing-window helpers consumed by DecdnGovernor's `_getVotes`
    // and quorum / proposalThreshold paths per ADR 036 § Formula. Each
    // performs an O(N) loop of cold SLOADs across the requested window.
    // `endEpoch` is the inclusive last epoch in the sum, typically
    // `uint64(proposalSnapshot / EPOCH_LENGTH)`.
    function bytesInWindow(
        address operator,
        uint64 endEpoch,
        uint64 N
    ) external view returns (uint256);

    function totalBytesInWindow(
        uint64 endEpoch,
        uint64 N
    ) external view returns (uint256);

    // Governance-mutable trailing-window length (default 13, bounded
    // [4, 26] per ADR 036 § Governable parameters). Stored on FeeRouter
    // as the single source of truth for the window length DecdnGovernor
    // reads from.
    function windowEpochs() external view returns (uint64);
    function setWindowEpochs(uint64 n) external;

    // Window length in force at `timepoint`. DecdnGovernor reads it at a
    // proposal's snapshot, so a setter change never shifts an in-flight
    // vote.
    function windowEpochsAt(uint48 timepoint) external view returns (uint64);

    // Immutables: the registry read on every deposit, and the epoch
    // length, which must equal `operatorRegistry.epochLength()`.
    function operatorRegistry() external view returns (IOperatorRegistry);
    function epochLength() external view returns (uint64);

    // Governance-set state ([§ Tunable Economics](#tunable-economics)).
    function feeRecipient() external view returns (address);
    function deliveryFloor() external view returns (uint256);

    // `setFeeRecipient` rejects the zero address and its caller, the
    // Timelock. A proposal that calls it is sensitive (ADR 009 § Sensitive
    // proposals).
    function setFeeRecipient(address newAddr) external;
    function setDeliveryFloor(uint256 newFloor) external;

    // `pause()` blocks `deposit` and `depositSweep`. A bridge message
    // that cannot deposit
    // stays unreceived and valid until unpause.
    function pause() external;
    function unpause() external;

    // ─── Events ───────────────────────────────────────────────────────
    // `epoch` is `uint64(block.timestamp / EPOCH_LENGTH)` at arrival.
    event Deposited(
        address indexed depositor,
        address indexed operator,
        uint256 amount,
        uint256 bytes,
        uint256 credit,
        uint64 indexed epoch
    );
    event DeliveryFloorUpdated(uint256 oldValue, uint256 newValue);
    event FeeRecipientUpdated(address indexed oldAddr, address indexed newAddr);
    event WindowEpochsUpdated(uint64 oldValue, uint64 newValue);
    event KnownPoolSet(address indexed adapter, uint32 indexed sourceDomain, address indexed pool, bool known);
}
```

**Notes:**

- **Epoch length is immutable** (1 week, constructor-set, equal to `OperatorRegistry.EPOCH_LENGTH` on the same chain; [ADR 042 § Epochs](042-participation-and-capacity-burn.md#epochs)). `bytesPerEpoch` and `totalBytesPerEpoch` are governance-canonical because `DecdnGovernor` derives served-bytes vote weight from them per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). A `FeeRouter` migration resets the vote-weight history until traffic refills the trailing window ([ADR 036 § Consequences > Negative](036-served-bytes-voting-weight.md#negative)).
- **`bytesPerEpoch` and `totalBytesPerEpoch` are the governance vote-weight source.** `DecdnGovernor._getVotes` sums `bytesPerEpoch(operator, e)` over the window, each epoch capped at the operator's paid capacity, and calls `bytesInWindow(operator, endEpoch, windowEpochs)` and `totalBytesInWindow(endEpoch, windowEpochs)` for the share cap. `DecdnGovernor` takes the `FeeRouter` address as a constructor argument.
- **Wash-trading defense.** The credit is priced on the USDC paid to the fee recipient. A pool with a low or zero protocol share earns little or no weight, and self-bought weight costs real USDC at a price set on the governance chain. The credit never exceeds `bytes`, so an over-declared capacity does not translate into governance influence. Only the operator itself or a known `PaymentPool` deployment credits an operator, so no party can fill an operator's room with bytes the operator did not redeem or deposit itself ([ADR 036 § Third-party credit](036-served-bytes-voting-weight.md#third-party-credit)). A direct `deposit` restores vote weight after a window with no sweeps: each participating operator deposits USDC for itself on the governance chain ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)).
- **`operatorRegistry` is immutable.** No setter re-points the participation source, so the payment path ends at a fixed registry ([§ Deployment Tiers](#deployment-tiers)).
- **`CctpSweepReceiver`.** The CCTP V2 adapter ([§ Bridge adapters](#bridge-adapters)). `receiveSweep(message, attestation)` is permissionless. Each sweep sets the receiver as `mintRecipient` and `destinationCaller`, so only the receiver can call `MessageTransmitterV2.receiveMessage` for it. The receiver accepts a message only if the outer `recipient` is the local `TokenMessengerV2` and the burn body's `mintRecipient` is the receiver. These checks reject a generic CCTP message that only names the receiver as `destinationCaller`. The receiver does not check the burn's sender: any burner can land a message, and `FeeRouter` credits it only if the sender is a known pool. The messenger itself accepts a burn message only from its `remoteTokenMessengers(sourceDomain)`. `U` is the rise in the receiver's USDC balance across `receiveMessage`, so a burn of any other token mints no USDC and credits nothing. The receiver decodes `hookData = abi.encode(SweepShare[])` and calls `FeeRouter.depositSweep(sourceDomain, pool, operator, bytes, share)` for each entry, with `U` split pro rata ([§ Bridge adapters](#bridge-adapters)). A standard-transfer message carries no expiration block, and CCTP nonce tracking makes each sweep land once. While `FeeRouter` is paused, `receiveSweep` reverts and the message stays valid. The receiver emits `SweepReceived(sourceDomain, pool, operator, amount)` for each deposited entry, where `pool` is the burn body's `messageSender`. The operator completes its sweeps with `decdn node receive-sweeps`. The command finds each batch that carries the operator's share, gets the batch message and its attestation from Circle's attestation service once, and calls `receiveSweep` once per message. It skips a message whose nonce the `MessageTransmitterV2` marks as used. No daemon task receives sweeps.
- **No `initialize(...)` helper.** Proxies are forbidden ([§ No proxy deployment patterns](#no-proxy-deployment-patterns)). The constructor plus post-deploy setters from `TimelockController` suffice.

##### Interface: PaymentPool (payment chain)

```solidity
interface IPaymentPool {
    // Pays `operatorBps` of each paid amount to `msg.sender` in the same
    // transaction. The rest accrues in `pending[msg.sender]` as
    // `(bytes, usdc)`. The pool does not clamp bytes.
    function redeemMany(Batch[] calldata batches) external;

    // Permissionless. Takes 1 to MAX_SWEEP_BATCH (32) operators and skips
    // an operator with no pending share; a repeated operator reads zero
    // after its first entry and is skipped. Needs a non-zero batch
    // total. Resets each swept `pending[operator]` and emits
    // `Swept(operator, bytes, usdc)` per operator, then calls CCTP V2
    // `depositForBurnWithHook` once for the total (`minFinalityThreshold`
    // 2000) with `mintRecipient` and `destinationCaller` set to
    // `sweepRecipient` (the governance-chain `CctpSweepReceiver`),
    // `maxFee = getMinFeeAmount(total)` (0 when the messenger has no such
    // function), and `hookData = abi.encode(SweepShare[])`. Emits
    // `SweepSent(total, maxFee)`. The operator has its own reason to
    // sweep: the sweep carries its vote weight.
    function sweep(address[] calldata operators) external;

    function pending(address operator) external view returns (uint256 bytes_, uint256 usdc);

    // Immutables: usdc, tokenMessenger, sweepRecipient, sweepDomain
    // (Ethereum is domain 0), disputeWindow, operatorBps, minDeposit,
    // pauser. Each has a public getter.
}
```

`PaymentPool` has no `OperatorRegistry` reference, no `FeeRouter` reference, no roles, and no governance. `disputeWindow` exceeds the chain's censorship window. The pool holds deposits plus the unswept protocol share, which `pending` tracks. `pause()` by the immutable `pauser` blocks `openPool` and `topUp`. `redeemMany` and `sweep` never pause. [ADR 003](003-payments.md#adr-003-payment-model) specifies the payment model.

##### No proxy deployment patterns

No deCDN contract uses proxy (upgradeable) deployment patterns. Production contract upgrades deploy new contracts at new addresses with state migration. This constraint ensures that EIP-712 domain separators computed in constructors (as `immutable`) remain valid for the contract's lifetime. A proxy migration to a different address or chain would invalidate all existing voucher signatures.

Payment-side contracts are not upgradeable and have no admin. Their domain binds the payment chain id and the pool address.

**Carve-out for non-signing helper addresses.** The immutability constraint applies only to the addresses that name an EIP-712 domain: `PaymentPool` (vouchers) and `OperatorRegistry` (the off-chain `StreamResponse`, `OriginAttestation` and client-binding signatures per [ADR 005 § Signer binding](005-protocol.md#signer-binding)). Some helper addresses, such as `OriginAssignment`'s vetting policy (`setVettingPolicy`), may be re-pointed via `GOVERNANCE_ROLE`-gated setters under the Timelock delay. `FeeRouter.feeRecipient` is re-pointable only through a sensitive proposal ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)). Helper addresses are not domain-separator inputs, so re-pointing them invalidates no signature.

**Build toolchain:** [Foundry](https://book.getfoundry.sh/) (forge, cast, anvil) for compilation, testing, and deployment.

#### Contract: OperatorRegistry

`OperatorRegistry` binds iroh NodeIds to operator addresses and holds each operator's TOKEN deposit. [ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn) specifies its economics. Its surface:

| Group | Functions | Pause |
| --- | --- | --- |
| Deposit | `fund(operator, amount)` (any caller), `withdraw(amount, to)` (`type(uint256).max` withdraws all), `rejoin()` | Never paused |
| Capacity | `declareMbps(mbps)` (at most `MAX_DECLARED_MBPS` = 1,000,000; the new `d` applies from the next epoch) | Paused |
| Registry | `registerNode(nodeId, multiaddrs, regionHint, termsHash, ed25519Signature)` (needs no deposit; joins from the next epoch when the deposit covers one epoch), `bindNodeId`, `reclaimNodeId`, `updateMultiaddrs`, `updateRegion`, `migrate(newAddress, acceptance)` | Paused |
| Exit | `deregisterNode()` (ends the run; the deposit stays withdrawable) | Never paused |
| Governance | `scaleK(bps, epoch)`, `setMinDeclaredMbps`, `setCurrentTermsHash`, `setMultiaddrUpdateCooldown`, `setMaxMultiaddrSize` (`GOVERNANCE_ROLE`); `pause` / `unpause` (`PAUSER_ROLE`) | Not applicable |
| Participation views | `isRegistered`, `isParticipating(op, e)`, `isActive(op)`, `participatingSince(op)`, `declaredMbpsAtEpoch(op, e)`, `nodeIdBoundEpoch(op)`, `migratedTo(op)` | Not applicable |
| Burn views | `k`, `minDeclaredMbps`, `currentRate()`, `cumulativeRate(e)`, `projectedDeposit(op)`, `depositOf(op)`, `declaredMbps(op)`, `floorMbps(op)`, `effectiveMbps(op)`, `migrationDigest(from, newAddress)`, `epochLength()`, `startEpoch` | Not applicable |

A settlement deducts the charge from the deposit. At the end of the same call, the registry burns every charge the call settled from its own balance with `ERC20Burnable.burn`, so the token must be burnable. Events: `Funded`, `Withdrawn`, `Charged`, `Joined`, `Lapsed`, `Left`, `EffectiveMbpsUpdated`, `MbpsDeclared`, `KScaled`, `MinDeclaredMbpsUpdated`, `Migrated`, `NodeRegistered`, `NodeIdBound(ethAddress, nodeId, boundEpoch)`, `NodeDeregistered`, `NodeIdReclaimed`, `TermsAccepted`, `RegionUpdated`. [§ Off-Chain Read API](#off-chain-read-api-client--node-bootstrap) lists the reads nodes and clients make.

##### Operator-terms acceptance

`OperatorRegistry` holds `currentTermsHash`, the governance-canonical hash of the operator terms, and enforces it at registration. `registerNode` takes a `termsHash` argument and reverts `TermsHashMismatch(provided, expected)` unless it equals `currentTermsHash`. The operator's own transaction carries `termsHash`, so it records the operator's assent, and a successful registration emits `TermsAccepted(nodeId, termsHash, timestamp)` as the on-chain record. A `migrate` acceptance signs `currentTermsHash` too, and the call emits `TermsAccepted` for the new address ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)). [ADR 019 § Operator Safety Obligations](019-node-onboarding.md#operator-safety-obligations) specifies what the terms contain and what the record does and does not evidence.

The hash is a governance parameter with two write paths, and both reject the zero sentinel (`ZeroTermsHash`):

- **At construction.** The genesis hash is a constructor argument (step 5 of [§ Constructor Dependencies](#constructor-dependencies)). Because the zero value reverts, a deployment cannot land with terms enforcement switched off.
- **Post-deployment.** `setCurrentTermsHash(bytes32)` is `GOVERNANCE_ROLE`-gated, so a terms revision passes through `DecdnGovernor` and the standard 48h timelock like every other parameter change. It emits `CurrentTermsHashUpdated(oldHash, newHash)`. There is no privileged owner path and no contract migration.

The parameter carries no `[floor, ceiling]` safety rail, because a hash has no monotonic direction to bound. The rail is instead a governance norm, which [ADR 019 § Operator Safety Obligations](019-node-onboarding.md#operator-safety-obligations) specifies. Enforcement is evaluated at registration only. A later bump binds new registrants. It does not narrow what an already-registered operator owes: the `TermsAccepted` record fixes the version a node assented to, not the ceiling of what governance may enforce.

### Deployment Order and Initialization Dependencies

Each tier has its own deployment order. Each contract's constructor requires the addresses of contracts deployed before it. The step numbers give the constructor dependency order, not the wall-clock order of the deploy script (`contracts/script/BaseProtocolDeploy.s.sol`). For example, the script deploys the `TimelockController` before TOKEN, because TOKEN deploys with the other targets and USDC is an external input.

**Governance chain.**

```mermaid
graph TD
    TOKEN["1. TOKEN or BetaToken (ERC-20, fixed supply)"]
    USDC["2. USDC (existing or testnet)"]
    TL["3. TimelockController"]
    ED["4. Ed25519Verifier"]
    OREG["5. OperatorRegistry"]
    FR["6. FeeRouter"]
    CSR["6b. CctpSweepReceiver"]
    PR["8. PublisherRegistry"]
    MVP["9. ManualVettingPolicy"]
    OA["10. OriginAssignment"]
    CB["11. ContentBlacklist"]
    GOV["12. DecdnGovernor"]

    OREG --> TOKEN
    OREG --> ED
    FR --> USDC
    FR --> OREG
    CSR --> FR
    CSR --> USDC
    OA --> OREG
    OA --> PR
    OA --> MVP
    GOV --> OREG
    GOV --> FR
    GOV --> TL
```

**Payment chain.** `PaymentPool` (step 7 below) is the only contract. It needs only USDC, the CCTP token messenger, the `CctpSweepReceiver` address and CCTP domain, and its constants. It deploys after `CctpSweepReceiver` because it takes the receiver's address. It needs no role grant and no other contract. Its sweeps earn vote weight only after a governance-chain proposal calls `FeeRouter.setKnownPool(CctpSweepReceiver, <payment-chain CCTP domain>, pool, true)` ([§ Bridge adapters](#bridge-adapters)). At genesis no operator has vote weight. If the Governor is the only proposer, operators first restore weight with direct deposits, and the listing passes one epoch later ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)).

#### Constructor Dependencies

| Step | Contract | Constructor Requires |
| --- | --- | --- |
| 1 | TOKEN or BetaToken | `Token(initialHolder)`: the constructor mints the fixed 1,000,000,000 supply to `initialHolder` ([ADR 026 § Supply and distribution](026-tokenomics.md#supply-and-distribution)). No `mint()` function exists. With `BETA_TOKEN=true` the deploy instead runs `BetaToken(distributor)`, which mints the same supply to the distributor. The distributor must be the deployer (`BetaDistributorNotDeployer`), because the deploy calls `setRegistry(operatorRegistry)` on the token right after step 5 ([ADR 042 § Beta TOKEN](042-participation-and-capacity-burn.md#beta-token)). |
| 2 | USDC | External (testnet faucet or mainnet address) |
| 3 | TimelockController | OZ `TimelockController(minDelay, proposers, executors, admin)` — `minDelay` is 48h ([ADR 009](009-governance.md#adr-009-governance-model)). Deployed first, so the deploy can refuse its address as the fee recipient before it builds `FeeRouter` (step 6). It becomes the `GOVERNANCE_ROLE` holder of every `AccessControl`-bearing contract at the handoff (`DEFAULT_ADMIN_ROLE` is renounced to no one at deploy end, not handed to the Timelock — see [§ Access Control Matrix](#access-control-matrix)). `proposers` is initialized empty and `PROPOSER_ROLE` is granted post-deploy (step 12) — to `DecdnGovernor` by default, or to the bootstrap multisig instead during the [ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase); `executors` is `[address(0)]` (anyone may execute after the delay). |
| 4 | Ed25519Verifier | None. The verifier is stateless and takes no constructor arguments; the deploy links the Smoo.th Crypto Lib EIP-6565 library into it. It must exist before `OperatorRegistry`, whose constructor takes its address and rejects the zero address (`ZeroAddress`). A later verifier revision deploys as a fresh contract, so an `OperatorRegistry` that adopts it deploys fresh too. The address is a constructor immutable, not a setter (see [ADR 003 § NodeId Ownership Verification](003-payments.md#nodeid-ownership-verification)). |
| 5 | OperatorRegistry | `(token, ed25519Verifier, admin, k, multiaddrUpdateCooldown, maxMultiaddrSize, currentTermsHash)`. The token, verifier and admin addresses are rejected as zero. `k` is the launch burn share per Mbps per epoch at 18 decimals, from the required `LAUNCH_K` deploy variable; the constructor rejects 0 ([ADR 042 § k](042-participation-and-capacity-burn.md#k)). The multiaddr parameters are bounds-checked with the same rails their setters enforce. `currentTermsHash` is the genesis operator-terms hash new registrants must accept per [§ Operator-terms acceptance](#operator-terms-acceptance) below; the constructor rejects the zero sentinel (`ZeroTermsHash`), so a terms-disabled deployment is not reachable. The constructor sets `minDeclaredMbps` to 100 and `startEpoch` to the epoch after deployment. `age_ramp_months` lives on `DecdnGovernor` (`setAgeRampMonths`, step 12). |
| 6 | FeeRouter | `(usdc, operatorRegistry, feeRecipient, epochLength, windowEpochs, deliveryFloor, admin)`. `feeRecipient` is the `FEE_RECIPIENT` deploy variable. The deploy reverts `FeeRecipientRequired` when `FEE_RECIPIENT` is unset. The deploy reverts `FeeRecipientIsTimelock` when `FEE_RECIPIENT` names the `TimelockController` from step 3 ([ADR 009 § Other protocol parameters](009-governance.md#other-protocol-parameters)). `epochLength` is 1 week, the canonical served-bytes voting-weight clock per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). `windowEpochs` is the initial trailing-window length (default 13, bounds-checked `[4, 26]` per [ADR 036 § Governable parameters](036-served-bytes-voting-weight.md#governable-parameters-with-safety-bounds)), and `deliveryFloor` is bounds-checked `[1, 1000]` (launch 1). The USDC, registry, fee recipient and admin addresses are rejected as zero, and `epochLength` is rejected as zero. See [§ FeeRouter construction notes](#feerouter-construction-notes). |
| 6b | CctpSweepReceiver | USDC address, local CCTP `MessageTransmitterV2` and `TokenMessengerV2` addresses, FeeRouter address. All are rejected as zero. No admin, no roles. See [§ Bridge adapters](#bridge-adapters). |
| 7 (payment chain) | PaymentPool | USDC address, CCTP `tokenMessenger`, the governance-chain `CctpSweepReceiver` address (`sweepRecipient`) and its CCTP domain (`sweepDomain`), `disputeWindow` (larger than the chain's censorship window; 48h in the reference deployment), `operatorBps` (`OPERATOR_BPS` in `DeployPaymentPool`, default 9000), `minDeposit` (0, dormant Sybil floor per [ADR 003 § Minimum deposit](003-payments.md#minimum-deposit)), `pauser` ([ADR 003](003-payments.md#adr-003-payment-model)). Every value is immutable. A pool is one deposit backing many capped signers to many nodes. |
| 8 | PublisherRegistry | None. Permissionless namespace creation (publisher identity is implicit on first call); namespace cap is stored on `PublisherRegistry` itself and updated via the governable setter `setMaxNamespacesPerPublisher` per [ADR 002 § Contract: PublisherRegistry](002-content-addressing.md#contract-publisherregistry). |
| 9 | ManualVettingPolicy | `ManualVettingPolicy(address admin, address initialVetter)`. The genesis `IVettingPolicy`. `admin` holds `DEFAULT_ADMIN_ROLE` + `GOVERNANCE_ROLE` at construction; the handoff hands `GOVERNANCE_ROLE` to the Timelock and renounces `DEFAULT_ADMIN_ROLE` to no one, like every target. `initialVetter` is seeded with `VETTER_ROLE`, whose admin is `GOVERNANCE_ROLE`. A production deploy rejects a zero `initialVetter` (`MissingInitialVetter`) — a network with no vetter can onboard no publisher, and served-bytes governance cannot start until data is published, so the deploy fails fast rather than shipping that deadlock. No other dependencies. Deployed just before `OriginAssignment`, which takes it as a constructor argument. See [ADR 011 § Vetting policies](011-content-takedown.md#vetting-policies). |
| 10 | OriginAssignment | OperatorRegistry, PublisherRegistry, and the vetting policy (`ManualVettingPolicy` at genesis; non-zero and required to be a contract, swappable via `setVettingPolicy`). No `ContentBlacklist` binding. The per-namespace origin cap is governance-controlled; vetting parameters, if any, live on the installed policy. See [ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority) and [§ OriginAssignment construction notes](#originassignment-construction-notes) below. |
| 11 | ContentBlacklist | `ContentBlacklist(address admin)`. The admin is rejected as zero and receives `DEFAULT_ADMIN_ROLE` + `GOVERNANCE_ROLE`. The contract takes no peer binding: it holds no funds and makes no external calls (see [ADR 011 § Contract: ContentBlacklist](011-content-takedown.md#contract-contentblacklist)). |
| 12 | DecdnGovernor | OZ Governor wrapper composing `Governor` + `GovernorCountingSimple` with its own Timelock plumbing, and a custom served-bytes vote source per [ADR 036 § Formula](036-served-bytes-voting-weight.md#formula) (`_getVotes` → `FeeRouter.bytesPerEpoch` capped per epoch by `OperatorRegistry.declaredMbpsAtEpoch`, share-capped, multiplied by `age_ramp(OperatorRegistry.participatingSince)`; `quorum` / `proposalThreshold` → `FeeRouter.totalBytesInWindow`). Constructor `(feeRouter, operatorRegistry, timelock)`, each non-zero and immutable, plus the fixed [ADR 009](009-governance.md#adr-009-governance-model) defaults (timestamp clock, 1-day delay, 7-day vote, 0.1% proposal threshold, 4% quorum, 10% per-operator voting cap (launch value, decrease-only) applied against bytes-weighted total). EIP-712 delegation per Governor Bravo. After deployment, `TimelockController.grantRole(PROPOSER_ROLE, address(decdnGovernor))` (and `CANCELLER_ROLE`); execution is open (`executors == [address(0)]`, step 3). A deploy that opts into the [ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase) grants those two roles to the bootstrap multisig instead and leaves the Governor with neither, so it is deployed and vote-wired but cannot propose until the transition batch moves both roles to it. The transition batch (`TransitionToGovernor.s.sol`, inputs `GOVERNANCE_TIMELOCK`, `DECDN_GOVERNOR`, `BOOTSTRAP_MULTISIG` and `CANCELLER_MULTISIG`) has five legs: grant the Governor `PROPOSER_ROLE` and `CANCELLER_ROLE`, revoke both from the bootstrap multisig, then grant `CANCELLER_ROLE` to the canceller multisig. The canceller multisig must hold code (`CancellerNotAContract`). It can cancel a queued operation and cannot propose or execute ([ADR 009 § Canceller](009-governance.md#canceller)). The Governor's constructor arguments are identical in both cases. |

#### FeeRouter construction notes

- **OperatorRegistry is an immutable dependency.** Each deposit path reads `OperatorRegistry.isParticipating(operator, epoch)` and `OperatorRegistry.declaredMbpsAtEpoch(operator, epoch)` on each deposit. `FeeRouter` and `OperatorRegistry` share the one 7-day epoch on the same chain, so the per-epoch clamp and `FeeRouter.bytesPerEpoch` epochs line up ([ADR 036 § Formula](036-served-bytes-voting-weight.md#formula)). The constructor reverts `EpochLengthMismatch` if the two lengths differ.
- **Fee recipient from genesis.** The constructor rejects a zero fee recipient, so every deposit has a destination. `DeployProtocol` checks after the handoff that `FeeRouter.feeRecipient()` is the configured recipient, and that `CctpSweepReceiver.feeRouter()` and `FeeRouter.operatorRegistry()` name the deployed contracts (`BindingNotWired`).

#### OriginAssignment construction notes

- **Vetting policy binding.** `OriginAssignment` takes the vetting policy as a constructor argument and rejects `address(0)` — a concrete policy exists from genesis, with no permissive bootstrap window. The genesis policy is `ManualVettingPolicy` (deployed at step 9). Governance re-points it later with `setVettingPolicy` (see [ADR 011 § Vetting policies](011-content-takedown.md#vetting-policies)); the binding is a helper-address re-point, not a domain-separator input, so it carries the standard 48h timelock.
- **Namespace 0.** `namespaceId == 0` has no authorized origins: no set is seated for it, `getOrigins(0)` is empty, and `isAuthorizedOrigin(0, op)` is always false.
- **No ContentBlacklist binding.** The seat set is a routing hint, and consumers of `getOrigins(...)` filter each operator against their registered-set snapshot themselves. `pruneInactiveOrigin` reads only `OperatorRegistry.isRegistered` and `OperatorRegistry.migratedTo`, so it needs no post-deploy wiring.
- **Emergency role.** The constructor sets `GOVERNANCE_ROLE` as the admin of `EMERGENCY_ROLE`. The deploy grants `EMERGENCY_ROLE` to the emergency multisig ([§ Post-Deployment Initialization](#post-deployment-initialization) step 1).

#### Post-Deployment Initialization

After all contracts are deployed, the deployer must execute these transactions before the system accepts user traffic:

1. **Grant the emergency roles** to the emergency multisig:

   ```solidity
   originAssignment.grantRole(EMERGENCY_ROLE, emergencyMultisig);
   operatorRegistry.grantRole(PAUSER_ROLE, emergencyMultisig);
   feeRouter.grantRole(PAUSER_ROLE, emergencyMultisig);
   ```

2. **Register regional bodies** (when jurisdictional bodies are constituted):

   ```solidity
   contentBlacklist.registerRegionalBody(regionKey, bodyAddress);
   ```

   The body is bound to `regionKey` and writes only that region's list (see
   [ADR 011 § Regional bodies](011-content-takedown.md#regional-bodies)).

3. **Hand off governance and renounce the admin key.** Each `AccessControl`
   contract hands `GOVERNANCE_ROLE` to the `TimelockController`, then renounces
   `DEFAULT_ADMIN_ROLE` to no one:

   ```solidity
   // For each contract with AccessControl:
   contract.grantRole(GOVERNANCE_ROLE, address(timelockController));
   contract.revokeRole(GOVERNANCE_ROLE, deployer);
   contract.renounceRole(DEFAULT_ADMIN_ROLE, deployer); // last role op on this target
   ```

   `DEFAULT_ADMIN_ROLE` is the admin of every other role, so a holder can
   `grantRole(GOVERNANCE_ROLE, anyAddress)` and hand a fresh account the whole
   governance surface with no vote and no Timelock delay — the master-key bypass
   of every other hardening. Renouncing it (holding it nowhere, not even on the
   Timelock) freezes the role table: `GOVERNANCE_ROLE` can no longer be granted
   or rotated, so governance migration is a redeploy. The roles that genuinely
   need rotation, `PAUSER_ROLE`, `EMERGENCY_ROLE` and `VETTER_ROLE`, are re-homed in each constructor to
   `GOVERNANCE_ROLE` admin, so a compromised off-chain key is still rotatable
   through a timelocked proposal. The deploy asserts no address holds
   `DEFAULT_ADMIN_ROLE` and that each rotatable role's admin is `GOVERNANCE_ROLE`.

> **Admin handover hardening:** the renounce is the last role operation on each
> target — once `DEFAULT_ADMIN_ROLE` has no holder, no admin-gated grant or revoke
> can succeed, so the `GOVERNANCE_ROLE` grant to the Timelock and its revoke from
> the deployer both precede it.

> **Deployment atomicity.** The post-deployment initialization steps (1–3) SHOULD be executed atomically via a multicall contract or a deployment script that reverts on any failure. A partially initialized system (e.g., `EMERGENCY_ROLE` granted but governance not yet handed off) could create a window where some security mechanisms work and others do not. The payment chain needs no initialization. No operator participates before `startEpoch`, the epoch after the registry's deployment, so no charge or vote credit can land in the deployment epoch. A Foundry deployment script with sequential `vm.broadcast()` calls provides sufficient atomicity at launch scale.

**Deployment inputs and outputs.** `DeployProtocol` reads `LAUNCH_K` (required, 18 decimals), `FEE_RECIPIENT` (required, never the Timelock) and `BETA_TOKEN` (default `false`) beside its other inputs. It writes the manifest `deployments/<chainId>.json` with the registry at `contracts.OperatorRegistry`, `launchK` and `betaToken` under `config`, and the fee recipient at `externalDeps.feeRecipient`. Each payment chain runs `DeployPaymentPool` with the governance chain's `CctpSweepReceiver` address (`SWEEP_RECIPIENT`) and `OPERATOR_BPS` (default 9000).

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
    ERC["ERC-20 Tokens<br/>(USDC, TOKEN)"]
    ED["Ed25519Verifier"]

    SPC -->|"safeTransferFrom / safeTransfer"| ERC
    SPC -.->|"CCTP sweep (cross-chain) via CctpSweepReceiver: USDC + bytes feed"| FR
    FR -->|"isParticipating / declaredMbpsAtEpoch"| OREG
    FR -->|"safeTransferFrom (caller to fee recipient)"| ERC
    GOV -->|"bytesPerEpoch / totalBytesInWindow (vote weight)"| FR
    GOV -->|"participatingSince / declaredMbpsAtEpoch"| OREG
    GOV -->|"setFeeRecipient / setWindowEpochs / setDeliveryFloor / setKnownPool"| FR
    GOV -->|"scaleK / setMinDeclaredMbps / setCurrentTermsHash"| OREG
    OA -->|"isRegistered(operator)"| OREG
    OA -->|"ownerOf(namespaceId)"| PR
    OA -->|"isVetted(publisher)"| MVP
    GOV -->|"registerRegionalBody / deregisterRegionalBody"| CB
    GOV -->|"setVettingPolicy / removeOrigin / setMaxOriginsPerNamespace"| OA
    GOV -->|"grantRole(VETTER_ROLE, vetter)"| MVP
    OREG -->|"safeTransferFrom / safeTransfer / burn"| ERC
    OREG -->|"verify(nodeId, messageHash, sig)"| ED
```

#### Complete Call Table

| Caller | Callee | Function | Authorization | Mutates Callee State |
| --- | --- | --- | --- | --- |
| PaymentPool | IERC20 (USDC) | `safeTransferFrom()` | Caller must have allowance | Yes |
| PaymentPool | IERC20 (USDC) | `safeTransfer()` | Caller holds balance | Yes |
| PaymentPool | CCTP `TokenMessengerV2` (payment chain) | `depositForBurnWithHook(...)` in `sweep(operators[])`; the message mints the batch total to `CctpSweepReceiver` on the governance chain, which deposits each operator's share into FeeRouter, with `hookData = abi.encode(SweepShare[])` ([ADR 026 § Fee split](026-tokenomics.md#fee-split)) | Permissionless; batch total non-zero | Yes |
| FeeRouter | OperatorRegistry | `isParticipating(operator, epoch)` (weight-credit gate), `declaredMbpsAtEpoch(operator, epoch)` (credit clamp) | Public (read-only) | No |
| FeeRouter | IERC20 (USDC) | `safeTransferFrom(caller, feeRecipient, amount)` (the whole deposit, same call) | Caller must have allowance | Yes |
| Governor | FeeRouter | `bytesPerEpoch(operator, epoch)`, `bytesInWindow(operator, endEpoch, N)`, `totalBytesInWindow(endEpoch, N)`, `windowEpochsAt(timepoint)`, `epochLength()` (vote-weight source per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight)); `setFeeRecipient(addr)`, `setWindowEpochs(n)`, `setDeliveryFloor(n)`, `setKnownPool(adapter, sourceDomain, pool, known)` (parameter updates, via the Timelock) | Public (read-only) for views; `GOVERNANCE_ROLE` on FeeRouter for setters; the fee recipient non-zero, and a proposal that sets it is sensitive ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)); `windowEpochs` bounded `[4, 26]` per [ADR 036 § Governable parameters with safety bounds](036-served-bytes-voting-weight.md#governable-parameters-with-safety-bounds); `deliveryFloor` bounded `[1, 1000]` | View: No / Setters: Yes |
| Governor | OperatorRegistry | `participatingSince(operator)` (tenure ramp), `declaredMbpsAtEpoch(operator, epoch)` (per-epoch clamp) per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight); `scaleK(bps, epoch)`, `setMinDeclaredMbps`, `setCurrentTermsHash`, `setMultiaddrUpdateCooldown`, `setMaxMultiaddrSize` (parameter updates via the Timelock). `scaleK` reverts unless `epoch` is the current epoch and the result is 50% to 120% of `k` at the epoch start and above 0; `minDeclaredMbps` bounded `[100, 1000]` ([ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters)) | Public (read-only) for views; `GOVERNANCE_ROLE` for setters | View: No / Setters: Yes |
| Governor | DecdnGovernor (self) | `setVoteCapBps(bps)`, `setAgeRampMonths(months)` — self-governance of the served-bytes vote-weight tunables ([ADR 036 § Formula](036-served-bytes-voting-weight.md#formula)); both checkpointed via `Checkpoints.Trace208` (snapshots read at proposal time) and emit `VoteCapBpsUpdated` / `AgeRampMonthsUpdated` | `onlyGovernance` (executed through the Governor's own timelock); `voteCapBps` launches at its 10% ceiling and is decrease-only within `[1%, 10%]` (100–1000 bps), `ageRampMonths` bounded `[1, 24]` | View: No / Setters: Yes |
| OriginAssignment | OperatorRegistry | `isRegistered(operator)` (`addOrigin` seating gate + `pruneInactiveOrigin` cleanup predicate), `migratedTo(operator)` (`pruneInactiveOrigin` moves a migrated operator's seat) | Public (read-only) | No |
| OriginAssignment | PublisherRegistry | `ownerOf(namespaceId)` | Public (read-only) | No |
| OriginAssignment | vetting policy | `isVetted(publisher)` (the installed `IVettingPolicy`; `addOrigin` gate + `isVettedPublisher` passthrough) | Public (read-only) | No |
| Governor | OriginAssignment | `setVettingPolicy(policy)`, `removeOrigin(namespaceId, operator)`, `setMaxOriginsPerNamespace(cap)`, `liftSuspension(namespaceId)` | `GOVERNANCE_ROLE` on OriginAssignment | Yes |
| Emergency multisig | OriginAssignment | `suspendNamespace(namespaceId, noticeDigest)`, `liftSuspension(namespaceId)` | `EMERGENCY_ROLE` on OriginAssignment | Yes |
| Governor | ContentBlacklist | `registerRegionalBody(region, body)`, `deregisterRegionalBody(region)` | `GOVERNANCE_ROLE` on ContentBlacklist | Yes |
| Regional body | ContentBlacklist | `addTag(region, tag, noticeDigest)`, `removeTag(region, tag)` | The body registered for `region` | Yes |
| ContentBlacklist | — | none: the contract makes no external calls | N/A | No |
| Governor | ManualVettingPolicy | `grantRole(VETTER_ROLE, account)` / `revokeRole(...)` — moves who may vet, no contract swap | `GOVERNANCE_ROLE` admins `VETTER_ROLE` | Yes |
| VETTER_ROLE holder | ManualVettingPolicy | `setVetted(publisher, vetted)` — approve or un-vet a publisher; an un-vet increments `nonces[publisher]` | `VETTER_ROLE` | Yes |
| Anyone (normally the publisher) | ManualVettingPolicy | `claimVetting(publisher, signature)` — vet `publisher` with a signed `Vetting(publisher, nonce)` approval | The EIP-712 signer holds `VETTER_ROLE` and `nonce == nonces[publisher]` | Yes |
| ManualVettingPolicy | — | none — the manual policy makes no external calls; every write is authorized by `VETTER_ROLE`, as caller or as signer | N/A | No |
| OperatorRegistry | Ed25519Verifier | `verify(nodeId, messageHash, signature)`: the NodeId ownership proof on `registerNode`, `bindNodeId`, and `reclaimNodeId`; a false return reverts `InvalidEd25519Signature` ([ADR 003 § NodeId Ownership Verification](003-payments.md#nodeid-ownership-verification)) | Public (read-only) | No |
| OperatorRegistry | IERC20 (TOKEN) | `safeTransferFrom()` (`fund`, from the caller) / `safeTransfer()` (`withdraw`, to `to`) / `ERC20Burnable.burn()` (each settlement burns the charge from the registry's balance) | Caller must have allowance; the registry holds the balance it transfers or burns | Yes |
| OperatorRegistry | `migrate` target (ERC-1271 account) | `isValidSignature(digest, acceptance)` through `SignatureChecker.isValidSignatureNow`, when the new address holds code; an EOA acceptance is checked with ECDSA and makes no call | Public (read-only) | No |

**Note:** No contract calls governance functions on another deCDN contract. The cross-contract state mutations are `FeeRouter.depositSweep()` (called by `CctpSweepReceiver`) and the TOKEN transfers and burns `OperatorRegistry` makes. Any caller may call `depositSweep` or `deposit`: each moves its USDC from the caller to the fee recipient. `depositSweep` credits only through a known pool, and `deposit` credits only its caller.

#### Off-Chain Read API (Client / Node Bootstrap)

The cross-contract call table above covers contract-to-contract interactions only. Off-chain components — clients and nodes — also need a stable set of view functions for cold-start peer discovery and live state inspection. These are specified in detail in the referenced ADRs but were not surfaced here, leaving room for them to be missed during contract scaffolding.

Enumerable state carries a `count()` + paged `getter(offset, limit)` pair so a consumer rebuilds a list from chain state rather than replaying event logs. Pages clamp to the backing length (an `offset` past the end returns an empty page). These are additive view surfaces — no state, event, or write path changes.

| Caller | Callee | Function | Used by | Reference |
| --- | --- | --- | --- | --- |
| Off-chain client/node | OperatorRegistry | `getRegisteredNodeCount() returns (uint256)` | Bootstrap pagination loop | [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), [ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model), [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) |
| Off-chain client/node | OperatorRegistry | `getRegisteredNodes(uint256 offset, uint256 limit) returns (NodeInfo[] page, bool[] active, uint64[] since, uint64[] boundEpoch)` | Cold-start peer discovery; `active[i]` is `isActive` (participates in the current epoch), `since[i]` is `participatingSince`, `boundEpoch[i]` is `nodeIdBoundEpoch` | [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), [ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model), [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) |
| Off-chain node | OperatorRegistry | `isParticipating(address operator, uint64 epoch) returns (bool)`, `participatingSince(address operator) returns (uint64)`, `nodeIdBoundEpoch(address operator) returns (uint64)` | DHT admission at each epoch boundary, and the node's own admission policy on tenure and bind epoch | [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale), [ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates) |
| Off-chain operator CLI | OperatorRegistry | `projectedDeposit(address operator)`, `currentRate()`, `effectiveMbps(address operator)`, `declaredMbps(address operator)`, `floorMbps(address operator)`, `depositOf(address operator)`, `migrationDigest(address from, address newAddress)` | `decdn node deposit fund` sizing, deposit status and epochs left, and the `migrate` acceptance | [ADR 042](042-participation-and-capacity-burn.md#the-deposit) |
| Off-chain client/node | OperatorRegistry | `nodeIdOf(address operator) returns (bytes32 nodeId, bool active)` | Bundled per-operator binding + activity lookup in one RPC. A node resolves its origin-discovery fallback from its `getRegisteredNodes` snapshot, which holds the same binding, and makes no per-lookup read ([ADR 022 § FIND_VALUE Flow](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup)). Storage per [ADR 003 § NodeId-to-Ethereum Binding](003-payments.md#nodeid-to-ethereum-binding) | [ADR 003](003-payments.md#nodeid-to-ethereum-binding), [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale) |
| Off-chain client/node | OperatorRegistry | `isActive(address operator) returns (bool)` | Single-purpose check that the operator participates in the current epoch, for callers that work with operator addresses and don't need the NodeId binding. Equivalent to the `active` field of `nodeIdOf(operator)` | [ADR 003](003-payments.md#nodeid-to-ethereum-binding), [ADR 042 § Participation](042-participation-and-capacity-burn.md#participation) |
| Off-chain client/node | OperatorRegistry | `isRegistered(address operator) returns (bool)` | Whether the operator holds a registered node; origins are registered and never participate. `OriginAssignment.addOrigin` reads it on-chain | [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), [ADR 042 § Origins](042-participation-and-capacity-burn.md#origins) |
| Off-chain client/node | OriginAssignment | `isAuthorizedOrigin(uint256 namespaceId, address operator) returns (bool)` | Discovery-time check: is this operator authorized to act as origin for this namespace | [ADR 005](005-protocol.md#adr-005-wire-protocol), [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment) |
| Off-chain client/node | OriginAssignment | `getOrigins(uint256 namespaceId) returns (address[])` | Discovery: list of authorized origin operators for a namespace; `getOrigins(0)` is empty — namespace 0 has no authorized origins | [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale) |
| Off-chain client/node | ContentBlacklist | `tagCount(bytes32 region) returns (uint256)`, `tags(bytes32 region, uint256 offset, uint256 limit) returns (bytes32[])`, `isTagged(bytes32 region, bytes32 tag) returns (bool)`, `regionalBodyOf(bytes32 region) returns (address)`, `regionOfBody(address body) returns (bytes32)` | Snapshot the tag set of each followed region without replaying events | [ADR 011 § Enumerating the deny-set](011-content-takedown.md#enumerating-the-deny-set) |
| Off-chain client/node | ContentBlacklist | `mutationCount() returns (uint256)`, `getMutations(uint256 from, uint256 limit) returns (Mutation[])` | Follow every list change after a snapshot: a node polls the count at the `safe` block and applies the new records in order | [ADR 011 § Following the mutation ledger](011-content-takedown.md#following-the-mutation-ledger) |
| Off-chain node | OperatorRegistry | `getNodeByAddress(address operator) returns (NodeInfo)` | A node reads its own `regionHint` at each notice-list poll to compute its followed regions | [ADR 011 § Followed regions](011-content-takedown.md#followed-regions) |
| Off-chain client/node | OriginAssignment | `assignedNamespaceCount() returns (uint256)`, `assignedNamespaces(uint256 offset, uint256 limit) returns (uint256[])` | Enumerate every namespace with a live origin assignment from chain state, for discovery indexers that would otherwise replay `OriginAdded` events | [ADR 011](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment), [ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale) |
| Off-chain owner / client | PaymentPool | `ownerPoolNonce(address owner) returns (uint256)`, `getPools(address owner, uint256 offset, uint256 limit) returns (bytes32[])`, `getPool(bytes32 poolId) returns (Pool)`, `getPoolsByIds(bytes32[] poolIds) returns (Pool[])`, `getAuthorization(bytes32 poolId, address signer) returns (Authorization)`, `getAuthorizations(bytes32[] poolIds, address[] signers) returns (Authorization[])`, `getWatermark(bytes32 poolId, address signer, address provider) returns (Lane)`, `getWatermarks(bytes32[] poolIds, address[] signers, address[] providers) returns (Lane[])`, `isIssuer(bytes32 poolId, address issuer) returns (bool)`, `getIssuers(bytes32[] poolIds, address[] issuers) returns (uint64[])` | A node confirms the issuer of a capability that a key other than the owner signed with `getIssuers`, batched with its other admission reads. An owner recovers its pools after a restart by recomputing each `poolId` from its own nonce sequence and reading `getPool`; a node reconstructs its lanes from its own persisted store and confirms each via `getWatermark`, because a pool names no provider and is not node-enumerable. A node confirms the unseen pools and signers of its admissions in batches: `getPoolsByIds` for pools and `getAuthorizations` for signers. An unknown id reads as a zero record. A redeemer reads its planned lanes with `getWatermarks` before it submits. It sends one call for each batch of lanes, not one call for the whole plan set. The batch size is node policy, not a protocol constant. It drops each lane the chain shows settled. A client that presents a capability reads `getAuthorization` for its own signer when a node refuses it with `NotFound`, to tell a spent or expired registration from a cache miss. | [ADR 003](003-payments.md#adr-003-payment-model) |

##### Bootstrap pattern

(per [ADR 012 § Bootstrap](012-client.md#bootstrap-procedure)): paginated `getRegisteredNodes(offset, 100)` calls until a page returns fewer than `limit` results. For PoC scale (tens of nodes) a single call suffices; the pagination pattern is preserved so the same code works at production scale.

**Liveness caveat:** the registry is a cold-start *seed list*, not a liveness oracle. The chain has no liveness signal, so returned operators include participating but offline nodes. Clients filter to live peers via the path RTT of discovery opens after bootstrap.

##### Bootstrap Ranking

Design principles for forward compatibility:

1. **Return raw signals, not policy.** Surface registry views; let off-chain decide ranking. New ranking logic ships as client updates, not contract migrations.
2. **Region is on-chain, but the registry index is not sharded by it.** An operator's declared region is `OperatorRegistry` state, `NodeInfo.regionHint` ([ADR 030 § Region update](030-node-region-self-attestation.md#region-update)). A node reads its own `regionHint` there to choose the notice lists it follows ([ADR 011 § Followed regions](011-content-takedown.md#followed-regions)). What stays off-chain is *discovery* ranking: the registry index remains globally flat, `regionHint` rides along in each `getRegisteredNodes` tuple, and clients filter regionally themselves after bootstrap. If a region-keyed index ever becomes necessary for scale, it is an additive `bytes32 region => EnumerableSet` map — non-breaking.

Ranking is entirely a client concern and needs no dedicated on-chain surface. `getRegisteredNodes(...)` returns the registered-operator page `NodeInfo[]` (`nodeId`, `ethAddress`, `active`, `lastMultiaddrUpdate`, `multiaddrs`, `regionHint`) as the cold-start peer set, alongside a parallel `bool[] active` computed on-chain per entry. That `active[]` column is the full `isActive` predicate (participates in the current epoch), which the raw `NodeInfo.active` registration flag is not. An origin, or an operator whose deposit lapsed, has `NodeInfo.active == true` but `active[i] == false`. A caller derives the participating set from `active[]` in the same call, with no per-entry `isActive` round-trip, and keeps the full page for any node→address binding it must retain, such as an origin's. Declared capacity is read separately via `declaredMbps(operator)`. From there a client shuffles the set. It orders the set region-first. It sends a discovery open to the first K candidates for liveness and blob-holding. It ranks them by the answers. The shuffle runs before the cut to K. So the client opens a random sample of K candidates. It does not open the first K entries of the registry array. Operators set that array order. A new operator takes the last position. A leaving operator moves the last operator into its position. [ADR 022 § FIND_VALUE Flow — Lookup integrity](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup) applies the same requester-side defense on the node. The discovery answer is a strictly fresher signal than any historical on-chain record, since it answers "will this peer serve me *now*" rather than "did this peer serve someone once". A client that wants a settlement-recency prior before spending its first discovery open can index `FeeRouter.SweepReceived`, which carries the operator address; that needs no `OperatorRegistry` surface and no cross-contract call.

### Fund Flow Diagrams

#### USDC Flow (Payments)

The payments flow has two tiers joined by a CCTP sweep:

```mermaid
flowchart TD
    subgraph PCH["Payment chain"]
        Client["Client (USDC holder)"]
        PC["PaymentPool<br/>(deposits + unswept protocol share)"]
    end
    subgraph GCH["Governance chain"]
        CSR["CctpSweepReceiver<br/>(no persistent balance)"]
        FR["FeeRouter<br/>(holds no USDC)"]
        FeeRecipient["Fee recipient"]
    end
    Provider["Provider (node operator EOA)"]

    Client -->|"openPool() / topUp()<br/>deposit USDC (one pool)"| PC
    PC -->|"redeemMany(): operatorBps same-tx"| Provider
    PC -->|"reclaim(): unspent remainder"| Client
    PC -->|"sweep(operators): CCTP burn + hook<br/>(protocol share + bytes feed)"| CSR
    CSR -->|"depositSweep(sourceDomain, pool, operator, bytes, share)"| FR
    FR -->|"whole deposit, same call"| FeeRecipient
```

The fee split is in [ADR 026 § Fee split](026-tokenomics.md#fee-split). In the reference deployment the operator keeps 90% at redemption and the fee recipient receives the swept 10%.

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

Each settlement burns the charge for the epochs since the operator's last settlement ([ADR 042 § The rate index and the lazy charge](042-participation-and-capacity-burn.md#the-rate-index-and-the-lazy-charge)). `withdraw` returns the rest of the deposit to `to` in the same call. A deregistered or lapsed operator withdraws everything. `fund`, `withdraw`, `rejoin` and `deregisterNode` are never paused, so a pause never holds an operator's deposit.

#### Contracts Holding Funds Summary

| Contract | Token | Source | Release Condition |
| --- | --- | --- | --- |
| PaymentPool (payment chain) | USDC | Owner pool deposits plus the unswept protocol share (tracked in `pending`) | `redeemMany()` (operator share), `sweep()` (protocol share), `reclaim()` |
| CctpSweepReceiver | USDC (transient within the receive transaction) | CCTP mint of one sweep | `FeeRouter.depositSweep` per operator entry in the same transaction |
| FeeRouter | None | None: `deposit` and `depositSweep` move USDC from the caller straight to the fee recipient | Not applicable |
| OperatorRegistry | TOKEN | `fund(operator, amount)` from any caller | `withdraw(amount, to)` by the operator, at any time, after settlement; each settlement burns the charge |

(`PublisherRegistry` and `OriginAssignment` hold no funds — they are pure registry contracts.)

### Access Control Matrix

All role-based access uses OpenZeppelin `AccessControl`. `DEFAULT_ADMIN_ROLE` is the admin of every other role — a holder can grant and revoke all of them — so the deploy renounces it to no one and the role table freezes (see [§ Post-Deployment Initialization](#post-deployment-initialization) step 3). After the freeze, no one can grant `GOVERNANCE_ROLE` again. Thus each contract reverts `renounceRole(GOVERNANCE_ROLE, …)` (`GovernedAccessControl`), and no proposal can leave a contract without governance. A holder can renounce every other role. The rotatable off-chain-key roles (`PAUSER_ROLE`, `EMERGENCY_ROLE`, `VETTER_ROLE`) are instead admined by `GOVERNANCE_ROLE`, so governance can rotate a compromised key through a timelocked proposal without a master key existing anywhere. Named roles below (`GOVERNANCE_ROLE`, `EMERGENCY_ROLE`, `PAUSER_ROLE`, `VETTER_ROLE`) formalize the implicit access patterns described across source ADRs into concrete `AccessControl` role identifiers for implementation.

#### Additive contract surface

New top-level contracts integrate with the launch-time set via standard `AccessControl` role grants — governance can grant new roles or revoke existing ones via the standard 7-day vote + 48-hour timelock path, without contract changes, state migration, or redeploy of the existing contracts. The launch-time interface surface (function signatures and events on `PaymentPool`, `FeeRouter`, `OperatorRegistry`) is treated as stable for cross-contract integration. The pledge is scoped to what is deployed: it binds from the launch deployment onward, and signature changes ahead of that deployment — where no integrator and no live pool exists to break — are ordinary design work, not breaks of it. Concretely: `openPool` is permissionless, TOKEN is a fixed-supply `ERC20` with `ERC20Burnable` and `ERC20Permit` (per [ADR 026 § Supply and distribution](026-tokenomics.md#supply-and-distribution)), and no contract is locked to a specific set of integrators. Future contract surfaces deploy as additive top-level contracts, not as upgrades or migrations of the launch set.

#### Role Assignments

| Role | Contract | Authorized Functions | At-launch holder | Steady-state holder |
| --- | --- | --- | --- | --- |
| `DEFAULT_ADMIN_ROLE` | All contracts | Admin of every other role (grant/revoke) | Deployer EOA (transient) | **Renounced — no holder** (role table frozen; migration = redeploy) |
| `GOVERNANCE_ROLE` | OriginAssignment | `setVettingPolicy()`, `removeOrigin()`, `setMaxOriginsPerNamespace()`, `liftSuspension()`; admin of `EMERGENCY_ROLE` | Admin | Governor via timelock |
| `EMERGENCY_ROLE` | OriginAssignment | `suspendNamespace()` (14-day term, once per namespace), `liftSuspension()` | Emergency multisig | 3-of-5 multisig; permanent, no sunset ([ADR 009 § Emergency Multisig](009-governance.md#emergency-multisig)); admined by `GOVERNANCE_ROLE`, so rotatable via timelocked proposal after the admin renounce |
| `GOVERNANCE_ROLE` | ManualVettingPolicy | admin of `VETTER_ROLE` (`grantRole` / `revokeRole` — decides who vets) | Admin | Governor via timelock |
| `VETTER_ROLE` | ManualVettingPolicy | `setVetted(publisher, bool)`; signs the `Vetting` approvals `claimVetting` accepts (EOA holders only) | `initialVetter` (may be unset) | Operator EOA / sign-up service key / multisig / Safe / Governor, as governance appoints |
| `GOVERNANCE_ROLE` | ContentBlacklist, FeeRouter, OperatorRegistry, PublisherRegistry | `registerRegionalBody()`, `deregisterRegionalBody()` (ContentBlacklist); `setFeeRecipient(...)`, `setWindowEpochs(...)`, `setDeliveryFloor(...)`, `setKnownPool(...)` (FeeRouter); `scaleK`, `setMinDeclaredMbps`, `setCurrentTermsHash`, `setMultiaddrUpdateCooldown`, `setMaxMultiaddrSize` (OperatorRegistry); `setMaxNamespacesPerPublisher` (PublisherRegistry) | Admin | Governor via timelock |
| `PROPOSER_ROLE` | TimelockController | `schedule()`, `scheduleBatch()` | Bootstrap multisig (or `DecdnGovernor` on a testnet deploy with no `BOOTSTRAP_MULTISIG`) | `DecdnGovernor` after the transition batch ([ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase)) |
| `CANCELLER_ROLE` | TimelockController | `cancel()` | Same holder as `PROPOSER_ROLE` | `DecdnGovernor` and the canceller multisig after the transition batch; the canceller multisig can cancel a queued operation and cannot propose or execute ([ADR 009 § Canceller](009-governance.md#canceller)) |
| `PAUSER_ROLE` | Every governance-chain `SunsettingPausable` contract (OperatorRegistry, FeeRouter) | `pause()`, `unpause()` | Emergency multisig | 3-of-5 multisig; `pause()` reverts after each contract's immutable `pauseDeadline` (12 months from its construction); admined by `GOVERNANCE_ROLE`, so a compromised pauser is rotatable via timelocked proposal after the admin renounce |
| (none) | PaymentPool | `pause()` (blocks `openPool` and `topUp` only) | Immutable `pauser` address (the emergency multisig) | Same address; `PaymentPool` has no roles and no admin, and `pause()` reverts after its 365-day sunset |
| Regional body (registration, not a role) | ContentBlacklist | `addTag(region, …)`, `removeTag(region, …)` for its one registered region | Not registered at launch | Per-jurisdiction multisig |

#### Governance-Controlled Parameters

[§ Tunable Economics](#tunable-economics) lists every governance-controlled parameter with its contract bounds. [ADR 009 § Governable Parameters with Safety Bounds](009-governance.md#governable-parameters-with-safety-bounds) gives the rationale for each bound, and [ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters) covers the burn. `PaymentPool` parameters (`disputeWindow`, `operatorBps`, `minDeposit`) are immutables with no governance bound.

Sensitive proposals carry a higher bar. A proposal that calls `setFeeRecipient`, targets the Timelock, targets the Governor (except `setVoteCapBps`), calls `grantRole`, `revokeRole` or `renounceRole` (except for `VETTER_ROLE`), or calls `registerRegionalBody` or `deregisterRegionalBody` needs two thirds of the votes cast, votes for of at least 20% of the window's credited bytes, and a Timelock delay of at least 7 days ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)).

#### Emergency Multisig (Production)

- 3-of-5 threshold multisig
- Can pause every `SunsettingPausable` contract (`pause()`)
- Can suspend a namespace once, for a 14-day term, with `OriginAssignment.suspendNamespace` ([ADR 011 § Namespace suspension](011-content-takedown.md#namespace-suspension))
- Holds no role on `ContentBlacklist`
- **Cannot** move funds, modify fee parameters, or grant roles. A pause never blocks `OperatorRegistry.fund`, `withdraw`, `rejoin` or `deregisterNode` ([ADR 042 § Pause](042-participation-and-capacity-burn.md#pause))
- **Capability-split sunset:** the protocol-wide `pause()` reverts after each contract's own `pauseDeadline`, fixed at construction as `block.timestamp + 365 days` (immutable, per-contract, via the shared `SunsettingPausable` base). After that deadline `paused()` returns false, so a pause in force ends at the sunset. Namespace suspension does **not** sunset. It discharges a permanent, time-critical legal duty and touches no economic, fund or governance lever ([ADR 009 § Emergency Multisig](009-governance.md#emergency-multisig))

### Reentrancy Analysis

Every state-mutating function that makes an external call is listed below with its guards and call pattern.

#### PaymentPool

| Function | External Calls | Guards |
| --- | --- | --- |
| `openPool(deposit)` | `IERC20.safeTransferFrom()` | `nonReentrant`, checks-effects-interactions. Names no provider — node-active gating is off-chain at node selection, not at open. The credited deposit must meet the immutable `minDeposit` (dormant at 0 — [ADR 003 § Minimum deposit](003-payments.md#minimum-deposit)). |
| `topUp()` | `IERC20.safeTransferFrom()` (from the caller) | `nonReentrant`, checks-effects-interactions; open to any caller on an `Open` pool, because `reclaim` refunds the unspent rest to the owner |
| `redeemMany(batches[])` | `IERC20.safeTransfer()` (`operatorBps` of the paid total to `msg.sender`); the rest accrues in `pending[msg.sender]` as `(bytes, usdc)`. Each voucher contributes `paid = min(desired, capRoom, remaining)` (`desired = claimed − lane.paid`, and `claimed = cumulative + chainIndex × chunkPrice` once the packed `chainMeter` word yields `chunkPrice`/`chainIndex` and a bounded walk of at most `MAX_CHAIN_LENGTH` keccaks verifies `preimage` against the voucher's `chainRoot` — see [ADR 003 § Chain walk and redemption cost](003-payments.md#chain-walk-and-redemption-cost)) and the bytes accrued are paid-proportional (`mulDiv(bytesDelta, paid, desired)`); the pool does not clamp them. Every voucher is redeemed for `msg.sender`, which is what lets one call settle the batch. The pool reads no `OperatorRegistry` state, so any address can be a payee. Each `{poolId, capabilities[], vouchers[]}` group gates its pool's status once and advances its `totalRedeemed` in one write. The lane watermark advances by `paid`, not to `claimed`, so a partially-drained draw is retriable; a voucher paying `0` is skipped with no state written. A caller error (a closed pool's group, a capability signed by neither the owner nor an issuer, a bad voucher signature, or a malformed chain) is also skipped with no state written, and one `ClaimsRejected` reports each one, so it never blocks the rest of the batch | `nonReentrant`, checks-effects-interactions across the whole batch |
| `sweep(operators[])` | CCTP `TokenMessengerV2.depositForBurnWithHook()` (burns the batch total of the listed operators' `pending` USDC in one call; hook data carries one `(operator, bytes, usdc)` entry per operator) | `nonReentrant`, checks-effects-interactions (each `pending[operator]` resets before the call); permissionless; 1 to `MAX_SWEEP_BATCH` operators; skips an operator with no pending share; batch total non-zero; never pauses |
| `reclaim()` | `IERC20.safeTransfer()` (remainder to owner) | `nonReentrant`, checks-effects-interactions |

#### OperatorRegistry

Every call that settles an account first appends the rate index through the current epoch, then charges the operator. The call burns its settled charges as its last step ([ADR 042 § The rate index and the lazy charge](042-participation-and-capacity-burn.md#the-rate-index-and-the-lazy-charge)). The burn is a call to the immutable TOKEN, which has no transfer hook.

| Function | External Calls | Guards |
| --- | --- | --- |
| `fund(operator, amount)` | `IERC20.safeTransferFrom()` (TOKEN from the caller), `ERC20Burnable.burn()` (settlement) | `nonReentrant`; never paused; non-zero `operator` and `amount`; reverts `AddressMigrated` for a migrated address. Joins a registered operator with no run when the caller is the operator and the deposit covers one epoch. A fund from another caller only adds to the deposit |
| `withdraw(amount, to)` | `ERC20Burnable.burn()` (settlement), `IERC20.safeTransfer()` (TOKEN to `to`) | `nonReentrant`; never paused; settles before the balance check; `amount ≤` settled deposit (`InsufficientDeposit`); `type(uint256).max` withdraws all |
| `rejoin()` | `ERC20Burnable.burn()` (settlement) | `nonReentrant`; never paused; caller registered, holds no run (`AlreadyParticipating`), deposit covers one epoch at the current rate |
| `declareMbps(mbps)` | `ERC20Burnable.burn()` (settlement) | `nonReentrant`, `whenNotPaused`; `mbps ≤ MAX_DECLARED_MBPS` (`DeclaredMbpsTooHigh`); during a run, applies a floor cut and records the new `d` from the next epoch |
| `registerNode(...)`, `bindNodeId(...)`, `reclaimNodeId(...)` | `Ed25519Verifier.verify()`; `ERC20Burnable.burn()` (settlement on `registerNode`, and on `reclaimNodeId` for a displaced registered holder) | `nonReentrant`, `whenNotPaused`; `registerNode` needs `termsHash == currentTermsHash` and no deposit |
| `deregisterNode()` | `ERC20Burnable.burn()` (settlement) | `nonReentrant`; never paused; ends the run |
| `migrate(newAddress, acceptance)` | `SignatureChecker.isValidSignatureNow()` (ERC-1271 call when `newAddress` holds code), `ERC20Burnable.burn()` (settlement) | `nonReentrant`, `whenNotPaused`; caller registered; target unused (`MigrationTargetUsed`); acceptance over `migrationDigest(from, newAddress)` (`InvalidAcceptance`) |
| `scaleK(bps, epoch)`, `setMinDeclaredMbps(n)` | None (state change only) | `GOVERNANCE_ROLE`; `scaleK` epoch-bound (`WrongEpoch`) and step-limited (`KStepOutOfBounds`); `setMinDeclaredMbps` bounded `[100, 1000]` |
| `updateRegion(newRegion)` | None (state change only) | `whenNotPaused`; caller is a registered operator; `newRegion` at most `MAX_REGION_HINT_BYTES` (reverts `RegionHintTooLong`); no cooldown ([ADR 030 § Region update](030-node-region-self-attestation.md#region-update)) |
| `isParticipating(op, e)`, `participatingSince(op)`, `declaredMbpsAtEpoch(op, e)`, `projectedDeposit(op)`, `isActive(op)`, `isRegistered(op)` | None (read-only) | N/A |

#### FeeRouter

| Function | External Calls | Guards |
| --- | --- | --- |
| `depositSweep(sourceDomain, pool, operator, bytes, amount)` and `deposit(bytes, amount)` | `OperatorRegistry.isParticipating(operator, epoch)` and `OperatorRegistry.declaredMbpsAtEpoch(operator, epoch)` (reads), then `IERC20.safeTransferFrom(caller, feeRecipient, amount)`. Derives `epoch = uint64(block.timestamp / epochLength)` at arrival and increments both `bytesPerEpoch[operator][epoch]` and `totalBytesPerEpoch[epoch]` by the USDC-backed credit, clamped to the operator's paid capacity for the epoch. `depositSweep` credits only from a known pool of the caller; `deposit` credits only the caller. These counters are the governance-canonical served-bytes vote-weight source per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). Emits `Deposited`. | `nonReentrant`, checks-effects-interactions; any caller; reverts if paused |
| `CctpSweepReceiver.receiveSweep(message, attestation)` | `MessageTransmitterV2.receiveMessage()` (mints USDC to the receiver), then `FeeRouter.depositSweep(sourceDomain, pool, operator, bytes, share)` per entry, with `U` split pro rata to the entry amounts. Emits `SweepReceived` per deposited entry. | `nonReentrant`; permissionless; holds no state |
| `setFeeRecipient(addr)`, `setWindowEpochs(n)`, `setDeliveryFloor(n)`, `setKnownPool(adapter, sourceDomain, pool, known)` | None (state change only) | `GOVERNANCE_ROLE` (Governor via timelock); `setFeeRecipient` rejects the zero address and its caller (`RecipientIsGovernance`); `setKnownPool` rejects a zero adapter or pool (`ZeroAddress`) and emits `KnownPoolSet`; `setDeliveryFloor` bounded `[1, 1000]`. `setWindowEpochs` bounded `[4, 26]` per [ADR 036 § Governable parameters](036-served-bytes-voting-weight.md#governable-parameters-with-safety-bounds) |

> **Operator guarantee.** The operator share `operatorBps` is paid on the payment chain at redemption and is immutable. Governance cannot lower it.

#### PublisherRegistry

| Function | External Calls | Guards |
| --- | --- | --- |
| `createNamespace()` | None (state change only) | Permissionless; per-address namespace cap (`maxNamespacesPerPublisher`) enforced. First successful call implicitly registers the caller as a publisher. |
| `transferNamespace()` | None (state change only) | Caller must own the namespace. A new offer replaces the open one; `address(0)` withdraws it |
| `acceptNamespace()` | None (state change only) | Caller must be the pending owner (explicit acceptance); recipient must be under `maxNamespacesPerPublisher` (the anti-squatting cap is enforced on receipt too, so it can't be bypassed by transferring in namespaces minted under throwaway addresses — self-transfers are exempt) |

No external calls; no funds held. The contract therefore inherits no `ReentrancyGuard` — there is no external call to re-enter through, so a guard would be dead weight (every function is pure storage bookkeeping).

#### OriginAssignment

| Function | External Calls | Guards |
| --- | --- | --- |
| `addOrigin(namespaceId, operator)` | `vettingPolicy.isVetted(caller)` (read), `PublisherRegistry.ownerOf(namespaceId)` (read), `OperatorRegistry.isRegistered(operator)` (read) | Caller must own the namespace AND be vetted by the installed policy; the operator must be registered (`OperatorNotRegistered`), not already seated, and fit under `maxOriginsPerNamespace`. Validation covers only the operator being added |
| `removeOrigin(namespaceId, operator)` | `PublisherRegistry.ownerOf(namespaceId)` (read, non-governance callers only) | Either `GOVERNANCE_ROLE` or namespace owner; removal may drop the active set to zero — the namespace simply re-enters the unassigned state |
| `pruneInactiveOrigin(namespaceId, operator)` | `OperatorRegistry.isRegistered(operator)` (read, the guard), `OperatorRegistry.migratedTo` (read, per hop of the migration chain) | Permissionless; reverts `OperatorStillRegistered` if the operator is still registered. Moves the seat to the registered end of the operator's `migratedTo` chain when that address is not seated (`OriginMigrated`); otherwise removes it (`InactiveOriginPruned`) |
| `setVettingPolicy(policy)` | None (state change only) | `GOVERNANCE_ROLE`; rejects the zero address (a concrete policy is always installed) |
| `setMaxOriginsPerNamespace(uint256)` | None (state change only) | `GOVERNANCE_ROLE`; safety bounds enforced ([ADR 009](009-governance.md#adr-009-governance-model)) |
| `suspendNamespace(namespaceId, noticeDigest)` | None (state change only) | `EMERGENCY_ROLE`; non-zero `noticeDigest`; once per namespace. Fixed 14-day term ([ADR 011 § Namespace suspension](011-content-takedown.md#namespace-suspension)) |
| `liftSuspension(namespaceId)` | None (state change only) | `GOVERNANCE_ROLE` or `EMERGENCY_ROLE`; reverts unless the namespace is suspended; leaves `emergencySuspensionUsed` set |
| `isAuthorizedOrigin()`, `getOrigins()` (both empty / false while the namespace is suspended), `isSuspended()`, `suspendedUntil()`, `emergencySuspensionUsed()`, `isVettedPublisher()` (passthrough to the policy), `vettingPolicy()`, `assignedNamespaceCount()`, `assignedNamespaces()` | `isVettedPublisher` reads `vettingPolicy.isVetted`; the rest are local reads | N/A |

The vetting decision is a property of the installed policy, not `OriginAssignment` — see [ADR 011 § Vetting policies](011-content-takedown.md#vetting-policies) for the `ManualVettingPolicy` surface and the extension seam for future policies.

The contract holds no funds. It maintains an `EnumerableSet` of currently-authorized operators per registered namespace (`namespaceId != 0`). The seat set is a routing hint: consumers of `getOrigins(namespaceId)` check each returned operator against their registered-set snapshot and drop an unregistered one, whatever the stale `OriginAssignment` state. `pruneInactiveOrigin` is permissionless and keyed on `OperatorRegistry.isRegistered`. For an operator that left the registry, the prune is lazy storage cleanup, not a security primitive. For an operator that migrated, the prune moves the seat to the new address. Consumers route to the new address only after that prune ([ADR 011 § Contract: OriginAssignment](011-content-takedown.md#contract-originassignment)).

#### Payment-Pool Reentrancy

`PaymentPool` moves USDC on `openPool`, `topUp`, `redeemMany`, `sweep`, and `reclaim`. All such functions use `nonReentrant` guards and follow checks-effects-interactions, and all ERC-20 interactions use OpenZeppelin `SafeERC20` ([ADR 003](003-payments.md#adr-003-payment-model)). The payment token is USDC, fixed at deployment — a standard ERC-20 with no fee-on-transfer, rebase, default-pausable, or transfer-hook behavior.

### OpenZeppelin Framework Usage

deCDN contracts use audited OpenZeppelin components where applicable, rather than implementing security primitives from scratch. Every contract that holds storage, funds, or roles inherits the relevant bases below. The stateless `Ed25519Verifier` holds none of the three and therefore inherits no OZ base; it is the only row in [§ Contract Inventory](#contract-inventory) with an empty OZ column.

| OZ Contract | Used By | Purpose |
| --- | --- | --- |
| `AccessControl` | OperatorRegistry, FeeRouter, ContentBlacklist, OriginAssignment, ManualVettingPolicy, PublisherRegistry | Role-based function authorization. Every contract other than TOKEN, DecdnGovernor, `PaymentPool` (no roles), and the stateless Ed25519Verifier uses it; there is no owner-key surface anywhere in the system — `DEFAULT_ADMIN_ROLE` is renounced to no one at deploy end so no master admin key survives, and the `TimelockController` governs through `GOVERNANCE_ROLE` (which admins the rotatable `PAUSER`/`EMERGENCY`/`VETTER` roles) |
| `ReentrancyGuard` | Every `AccessControl` contract except PublisherRegistry, ContentBlacklist and ManualVettingPolicy, plus PaymentPool | `nonReentrant` modifier on state-mutating functions with external calls. PublisherRegistry, ContentBlacklist and ManualVettingPolicy omit it: pure storage bookkeeping with no external calls and no funds |
| `Pausable` (via the shared `SunsettingPausable` base) | OperatorRegistry, PaymentPool, FeeRouter | Emergency pause capability, gated by `PAUSER_ROLE` and expiring at each contract's immutable `pauseDeadline` per [§ Emergency Multisig](#emergency-multisig-production). ContentBlacklist and OriginAssignment are not pausable |
| `SafeERC20` | All contracts interacting with ERC-20 tokens | Safe wrappers for `transfer`, `transferFrom`, `approve` |
| `EIP712` | PaymentPool, ManualVettingPolicy | Domain separator for voucher verification (`PaymentPool`) and for the signed `Vetting` approval (`ManualVettingPolicy`). `OperatorRegistry` verifies no EIP-712 signature (its `migrate` acceptance is an EIP-191 personal message). Its address still names the domain of the off-chain `StreamResponse`, `OriginAttestation` and client-binding signatures, which no contract verifies ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). DecdnGovernor gets its domain separator through OZ `Governor` rather than inheriting `EIP712` directly |
| `SignatureChecker` | DecdnGovernor, OperatorRegistry | Unified EOA + ERC-1271 smart account signature verification for EIP-712 vote delegation and for the `migrate` acceptance ([ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support)). `PaymentPool` verifies its capability and voucher signatures with plain `ECDSA.tryRecover` over a compact pair ([ADR 003 § Voucher signatures are compact, and their signers are EOAs](003-payments.md#voucher-signatures-are-compact-and-their-signers-are-eoas)) |
| `ERC20` + `ERC20Burnable` + `ERC20Permit` | TOKEN | Fixed-supply fungible token with burn and gasless approvals. `BetaToken` uses `ERC20` + `ERC20Burnable`. `ERC20Votes` is omitted: Governor vote weight is derived from `FeeRouter` epoch accounting per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight), not from per-account checkpoint structures |
| `Checkpoints` | OperatorRegistry (through `DeclaredMbpsHistoryLib`), FeeRouter, DecdnGovernor | The per-operator history of `d` keyed by epoch, the `windowEpochs` history, and the Governor's parameter histories |
| `Governor` + `GovernorCountingSimple` | DecdnGovernor | Served-bytes-weighted voting; voting weight derived from `FeeRouter.bytesPerEpoch` capped per epoch by `OperatorRegistry.declaredMbpsAtEpoch`, share-capped, × `age_ramp(OperatorRegistry.participatingSince)`, per [ADR 036 § Formula](036-served-bytes-voting-weight.md#formula). The Governor schedules, executes and cancels through its immutable `TimelockController` itself, and queues a sensitive proposal with a delay of at least 7 days. EIP-712 delegation (Governor Bravo); 10% per-operator voting cap (launch value, decrease-only); OZ's `GovernorVotes` / `GovernorVotesQuorumFraction` are not used because vote weight is derived from FeeRouter epoch accounting rather than per-account checkpoints |
| `TimelockController` | TimelockController | Queued execution of governance proposals (48h minimum delay, 7 days for a sensitive proposal) |

**Rationale:** OpenZeppelin Contracts are the most widely audited Solidity library, used by the majority of production DeFi protocols. Using audited primitives for access control, reentrancy protection, token handling, and governance eliminates entire classes of implementation bugs and reduces the surface area that a security audit must cover to deCDN-specific business logic.

### Launch vs Steady-State Configuration

The contract surface is identical at launch and at steady state — every contract in [§ Contract Inventory](#contract-inventory) ships in a single audit pass. Behavioral differences across the network's lifecycle are governance-tunable parameters, not contract redeployments.

| Aspect | At launch (typical) | At steady state |
| --- | --- | --- |
| Fee split | `operatorBps` 9000 per pool: operator 90% at redemption, fee recipient 10% | Same; immutable per pool ([ADR 026 § Fee split](026-tokenomics.md#fee-split)) |
| `FeeRouter` fee recipient | `FEE_RECIPIENT` (required, never the Timelock) | Re-pointable by `setFeeRecipient` through a sensitive proposal |
| `DEFAULT_ADMIN_ROLE` holder | Deployer EOA (transient), renounced to no one at the end of deploy per [§ Post-Deployment Initialization](#post-deployment-initialization) step 3 | **No holder** — the role table is frozen; the `TimelockController` governs through `GOVERNANCE_ROLE` |
| `DecdnGovernor` activity | Deployed but in bootstrap-multisig phase (first 6–12 months); transition to full operator-weighted DAO voting via a one-shot transition the multisig executes when the operator set is broad enough per [ADR 026 § Governance](026-tokenomics.md#governance) | Active proposal stream under served-bytes-weighted voting per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) |
| Emergency multisig | Active (capability-split sunset: `pause()` expires at 12 months, unlawful-content removal permanent; bootstrap-governance multisig overlaps for the first 6–12 months) | `pause()` sunset; unlawful-content-removal capability permanent |
| Regional governance bodies | Not registered | Per-jurisdiction multisigs registered as needed |
| `TOKEN` supply | 1B at genesis; no mint function | Falls with every burn |
| Capacity burn | `d × k × totalSupply` per participating epoch at `LAUNCH_K`; `minDeclaredMbps` 100 ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)) | `k` moved by `scaleK` steps; `minDeclaredMbps` within `[100, 1000]` |
| `TimelockController` cancellers | The bootstrap multisig | `DecdnGovernor` and the canceller multisig ([ADR 009 § Canceller](009-governance.md#canceller)) |

**No contract migration is planned.** Tunable parameters (per [§ Tunable Economics](#tunable-economics)) carry the system from launch to steady state without redeployment.

## Consequences

### Positive

- Single reference document for all contract interactions, reducing audit scope ambiguity
- Explicit deployment order prevents initialization-order bugs
- Access control matrix makes privilege escalation paths visible and auditable
- OZ base contract prescriptions eliminate classes of implementation bugs before code is written
- Contract surface is intentionally small: `PaymentPool` is the only payment-chain contract and has no governance; `FeeRouter` receives sweeps, pays the fee recipient and keeps the served-bytes ledger with no claim machinery; `OperatorRegistry` holds the deposits and burns the capacity charge; there is no separate emissions contract and no standing insurance reserve

### Negative

- Must be kept in sync as other ADRs evolve — any change to contract interfaces in ADRs 003, 009, 011, or 026 requires updating this document
- Does not cover off-chain interaction patterns (voucher exchange, discovery opens, DHT discovery) — those remain in their respective ADRs
- Two contracts custody funds. `OperatorRegistry` (operator TOKEN deposits) sits on the governance chain. `PaymentPool` (USDC deposits and the unswept protocol share) sits on each payment chain. The governance chain also has the receive-transient `CctpSweepReceiver`. The audit covers value flow across the whole surface and across the CCTP sweep
- Each payment chain adds one `PaymentPool` deployment with its own immutables and its own censorship-window assumption

## References

- [ADR 003 — Payment Model](003-payments.md#adr-003-payment-model): PaymentPool specification, `PaymentPool.sweep` → `FeeRouter` sweep
- [ADR 009 — Governance Model](009-governance.md#adr-009-governance-model): Safety bounds, Governor, emergency multisig
- [ADR 002 — Content Addressing](002-content-addressing.md#adr-002-content-addressing): PublisherRegistry, namespaces
- [ADR 011 — Content Takedown and Origin Assignment](011-content-takedown.md#adr-011-content-takedown-and-origin-assignment): ContentBlacklist regional notice lists, OriginAssignment, namespace suspension, DAO origin authority
- [ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics): fee split, TOKEN supply, governance
- [ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn): `OperatorRegistry` deposit, burn, participation, `k` and the floor
- [OpenZeppelin Contracts](https://docs.openzeppelin.com/contracts/): Base contract framework
