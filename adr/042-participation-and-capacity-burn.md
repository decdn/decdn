# ADR 042: Participation and the Capacity Burn

**Status:** Accepted

## Context

An operator node routes DHT lookups, holds DHT records and holds vote weight. Each of these roles needs a price per identity. Without a price, one actor registers many identities, crowds the DHT and splits its vote weight past the per-operator cap.

The price must have these properties:

- It is paid per unit of declared capacity, per epoch.
- It is consumed. An operator that stops paying holds nothing from the payment that it can sell or redeem.
- Traffic, revenue and other operators do not change it.
- Nodes and contracts can read, for each epoch, which operators paid.
- The operator can take back what it has not used.
- An origin, which only serves the namespaces that seat it, takes part without it.

This ADR defines that price. The operator holds a TOKEN deposit in `OperatorRegistry`. Each epoch, the registry burns a share of TOKEN supply from the deposit, in proportion to the operator's declared capacity. An operator whose deposit pays an epoch participates in that epoch. Participation gates DHT admission and vote weight. The capacity an operator pays to burn for is its vote weight ([ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)).

## Decision

### Epochs

An epoch is 7 days. The epoch number is `block.timestamp / 7 days`. `OperatorRegistry.EPOCH_LENGTH` holds the length as a constant.

The registry's first charged epoch is `startEpoch`, the epoch after its deployment. No operator participates in the deployment epoch.

### The deposit

Each operator has one TOKEN deposit in `OperatorRegistry`. The deposit pays the burn and nothing else. It earns nothing. It gives no vote and no traffic. Governance cannot move it. Only the burn takes from it, and only the operator withdraws it.

- **`fund(operator, amount)`.** Any caller adds `amount` TOKEN from its own balance to `operator`'s deposit. The call settles the operator first ([§ The rate index and the lazy charge](#the-rate-index-and-the-lazy-charge)). An operator can top up from any wallet, so the node's keys stay on the node. A `fund` from the operator itself can join the operator. The operator joins from the next epoch when it is registered and has no run, and the new deposit covers one epoch at the current rate. A `fund` from another caller only adds to the deposit. It never starts a run. A run burns the deposit, so only the operator starts one. A `fund` from another caller must pay at least one epoch, with or without a run. Otherwise the call reverts `TopUpBelowOneEpoch(amount, minimum)` ([§ Top-ups from another caller](#top-ups-from-another-caller)). A `fund` for an address that migrated away reverts `AddressMigrated`. The call emits `Funded(operator, from, amount, newDeposit)`.
- **`withdraw(amount, to)`.** The operator sends `amount` of its deposit to `to`. The call settles first. `type(uint256).max` withdraws the whole settled deposit. The current epoch is already paid, so a withdrawal never escapes a charge. A withdrawal that leaves the deposit of a run short of one epoch at the current rate ends the run in the same call, and the capacity leaves the total from the next epoch. A run that has not started has paid nothing. Its end is an early end, and the registry emits `Left`. Without the early end, one deposit could start a run for each of many addresses and burn nothing. A started run lapses in the call. The registry emits `Lapsed(operator, epoch + 1)`, and the run's weight ends at once ([§ Lapse](#lapse)). The withdrawal never reverts because the deposit left is short of an epoch. Each withdrawal emits `Withdrawn(operator, to, amount, newDeposit)`.
- **`rejoin()`.** A registered operator with no run starts a new run from the next epoch. The deposit must cover one epoch at the current rate, or the call reverts `InsufficientDeposit`. A participating operator gets `AlreadyParticipating`.
- **Views.** `depositOf(op)` returns the settled deposit and the epoch it is settled through. `projectedDeposit(op)` returns the deposit after the charges due through the current epoch.

A pause never blocks `fund`, `withdraw`, `rejoin`, `deregisterNode` or a capacity cut ([§ Pause](#pause)).

#### Top-ups from another caller

A deposit usually has a rest that is short of one epoch. No epoch burns that rest, and the operator can withdraw it. A small top-up can complete the epoch, and the registry then burns the rest. For example, one epoch costs 1,000 TOKEN and the rest is 999 TOKEN. Without a minimum, a top-up of 1 TOKEN burns 999 TOKEN of the operator. A top-up that lands with no run has the same effect, because the next run burns the whole deposit.

A `fund` from a caller other than the operator therefore pays at least one epoch, with or without a run. The minimum is `effectiveMbps(operator) × k × totalSupply / 1e18`, read after the call settles the operator. With no run, this is the deposit that a join needs. The operator's own `fund` has no minimum.

While the rate and the operator's capacity stay the same, the caller pays for the epoch that it adds:

- A top-up of exactly one epoch adds one epoch and leaves the operator's rest as it was.
- A larger top-up can still complete an epoch with the operator's rest. The operator loses less than one epoch, and the caller pays more than the operator loses.

The operator can lose more than the caller paid when an epoch costs more after the top-up:

- **A raise.** The operator raises its declared capacity, or governance raises `k`. An operator that has declared nothing has a minimum of one epoch at the floor. It declares its capacity before it funds its deposit, as `decdn setup` does.
- **A move.** `migrate` adds the deposit that the target already holds to the moved deposit ([§ Migrate](#migrate)). The minimum for the target follows the target's own declaration, not the declaration that moves to it. `migrate` checks no minimum, because any caller could then block the move.

An operator that wants no more epochs withdraws the whole deposit before the next epoch starts. `deregisterNode` also ends the run, and nothing burns the deposit until the operator registers again. Each of the two calls also ends participation in the current epoch ([§ Participation](#participation)).

### Participation

An operator participates in epoch `e` when it is registered and its deposit paid the burn for `e`.

Participation comes in runs. A run is a sequence of consecutive epochs. It starts in the epoch after a join and ends at a lapse, an early end or an exit.

- **Join.** Three calls join an operator: `registerNode` with a deposit that covers one epoch, a `fund` that a registered operator with no run sends to its own deposit when the new deposit covers one epoch, and `rejoin()`. Each join emits `Joined(operator, sinceEpoch, floorMbps)`.
- **Lapse.** The run ends before the first epoch the deposit cannot pay ([§ Lapse](#lapse)). A `withdraw` that leaves a started run short of the next epoch also lapses the run in the same call ([§ The deposit](#the-deposit)).
- **Early end.** A `withdraw` that leaves a run that has not started short of its first epoch ends the run in the same call. The operator joins again with `fund` or `rejoin()`.
- **Exit.** `deregisterNode` ends the run. It emits `Left(operator, epoch)`.
- **`migrate`.** The run moves to the new address ([§ Migrate](#migrate)).

The registry views are listed in [ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry). `isParticipating(op, e)` reads false for epochs before the current run and projects epochs after the current one at the current rate. `participatingSince(op)` returns the first epoch of the current run, or 0 when there is none. `isActive(op)` is `isParticipating(op, currentEpoch)`. An origin with no run is registered and does not participate ([§ Origins](#origins)).

The charge for an epoch is made at its start. A run therefore starts, and a lapse takes effect, only at an epoch boundary. A run can also end within an epoch. `deregisterNode`, a `migrate` (for the old address) and a `withdraw` that leaves a started run short of the next epoch each end participation in the same call. The operator then loses participation and weight for the rest of that epoch, although the epoch is paid.

### The burn

Each epoch `e`, a participating operator pays:

```
burn(op, e) = d(op, e) × rate(e)
rate(e)     = k × totalSupply / 1e18
d(op)       = max(declaredMbps(op), floor(op))
```

- **Units.** `rate(e)` is TOKEN-wei per Mbps per epoch. `k` has 18 decimals ([§ k](#k)).
- **Supply.** `totalSupply` is the TOKEN total supply, read when epoch `e` is first appended to the rate index. Charges that are due but not yet settled still count in it. The rate is therefore a little higher than exact.
- **Inputs.** Nothing else enters the rate. Traffic, revenue, sweeps and other operators' declarations do not change it.
- **The charge is burned.** A settlement deducts the charge from the deposit and emits `Charged(operator, amount, throughEpoch)`. At the end of the same call, the registry burns every charge the call settled from its own balance with `ERC20Burnable.burn`. TOKEN has no mint after genesis, so supply only falls ([ADR 026 § Supply and distribution](026-tokenomics.md#supply-and-distribution)).
- **Supply never runs out.** At a constant `k`, each epoch burns a share of the remaining supply. The rate in TOKEN falls with supply.
- **Example.** With `k = 10⁻⁹` (`LAUNCH_K = 1e9`) and a 1,000,000,000 TOKEN supply, the rate is 1 TOKEN per Mbps per epoch. A 100 Mbps seat burns 100 TOKEN per epoch. 1,000 such seats burn about 5,200,000 TOKEN per year, about 0.5% of supply.

### The rate index and the lazy charge

The registry charges lazily. It settles an operator when a call next touches the operator's account. Views answer without a transaction.

- **The rate index.** The registry stores `I(e) = Σ rate(e')` for every epoch `e'` from `startEpoch` through `e`. It holds one append-only entry per epoch. The first state-changing call in an epoch appends that epoch and every skipped epoch before it. A skipped epoch takes the rate at catch-up time. `scaleK` also appends the current epoch before it changes `k`.
- **The account.** Each operator has a deposit, `paidThrough` (the epoch of its last settlement), the first epoch of its run, its floor and its declared capacity.
- **The charge.** A settlement charges `d × (I(end) − I(paidThrough))`. `end` is the current epoch, or the epoch before the lapse epoch when the deposit runs out first. The settlement sets `paidThrough` to the current epoch.
- **The lapse epoch.** The lapse epoch is the first epoch after `paidThrough` whose cumulative charge exceeds the deposit. `I` only grows, so a binary search over `I` finds it.
- **`d` is constant between settlements.** Every call that changes `d` settles the operator first: `declareMbps`, a join and `migrate`. The charge since the last settlement therefore uses one `d`.
- **Calls that settle.** `fund`, `withdraw`, `rejoin`, `declareMbps`, `registerNode`, `deregisterNode` and `migrate`.
- **Views.** `currentRate()` returns the current epoch's rate per Mbps. `cumulativeRate(e)` returns `I(e)`. Both project epochs not yet appended at the current rate.

### Next-epoch rules

The current epoch is always paid at the values it began with. Every change to the charge takes effect from the next epoch:

- A join starts the run in the next epoch.
- `declareMbps(mbps)` sets the declared capacity at once. During a run, the new `d` applies from the next epoch, and the registry emits `EffectiveMbpsUpdated(operator, fromEpoch, effectiveMbps)`. During a run, a raise of `d` needs a deposit that covers one epoch of the new `d` at the current rate. Otherwise the call reverts `InsufficientDeposit`. A cut needs no cover. Outside a run, the declaration only sets the value, and the next join checks the cover.
- `scaleK` appends the current epoch at the old `k` first, so the new `k` applies from the next epoch ([§ k](#k)).
- `setMinDeclaredMbps` reaches only operators that join after it ([§ The floor](#the-floor)).

`declaredMbpsAtEpoch(op, e)` reads a per-operator history of `d`, keyed by the epoch each value takes effect. It returns the value for `e`. It returns 0 before the operator's first run, and 0 for a migration target in the epoch of the move ([§ Migrate](#migrate)). It says nothing about participation. `DecdnGovernor` reads it for the capacity that counts and for each epoch of the ramp, and checks participation separately ([ADR 036 § Formula](036-capacity-voting-weight.md#formula)).

### The capacity total

`OperatorRegistry` keeps the network sum of `d` as an aggregate, keyed by the epoch each value takes effect. A join, a `rejoin`, a declaration, an early end, a leave and a lapse each write the aggregate at `epoch + 1`. Each write that adds capacity, or that keeps a run after a withdrawal, has a deposit that covers the next epoch at the current rate. A join and a raise check the cover. A withdrawal that leaves a run short ends it. So an operator cannot add capacity to the total for an epoch that its deposit does not pay. A lapse that later charges or a later rate change cause still waits for a settlement. A `migrate` moves the run and leaves the aggregate unchanged. Keys only grow, so a read for a past epoch never changes. `DecdnGovernor` reads the sum for quorum, proposal threshold and the share cap ([ADR 036 § The network capacity total](036-capacity-voting-weight.md#the-network-capacity-total)).

A lapse counts only after someone settles the operator, except a lapse from a withdrawal, which writes the total in the withdrawal call. `poke(operator)` is permissionless. It settles the operator's charges through the current epoch. `poke(operators[])` does the same for a batch with one burn for the whole call. A lapse that the settlement finds ends the run, and the aggregate drops from the next epoch. An operator with no run settles nothing. Any other call that settles the operator has the same effect. A lapsed operator that nobody has settled stays in the sum. The sum is therefore at least the sum of the participating operators' capacity. The difference raises the quorum, and it raises the share cap of every other operator ([ADR 036 § Lifting the cap with a second address](036-capacity-voting-weight.md#lifting-the-cap-with-a-second-address)). `poke` is never paused. Nodes have no incentive to settle a lapsed peer, and no node-side keeper does it. The foundation, or anyone, pokes lapsed operators in a batch.

### Lapse

An operator lapses at the first epoch its deposit cannot pay. The settlement that finds the lapse emits `Lapsed(operator, epoch)`. A withdrawal that leaves the deposit of a started run short of the next epoch also ends the run in the same call, and emits `Lapsed(operator, epoch + 1)` ([§ The deposit](#the-deposit)).

- The lapsed epoch and the epochs after it are not charged.
- The lapse leaves the capacity total from the next epoch once any caller settles the operator, for example with `poke(operator)` ([§ The capacity total](#the-capacity-total)). A lapse from a withdrawal writes the total in the withdrawal call, from the next epoch. It needs no settlement.
- The rest of the deposit stays the operator's to withdraw.
- A lapse is sticky. The operator stays out, also when the rate later falls far enough for its deposit to cover an epoch.
- `rejoin()`, or a `fund` that the operator sends from its own address, brings the operator back from the next epoch. The deposit must cover one epoch at the current rate. The new run restarts tenure.
- A `fund` from another caller only adds to the deposit. It does not bring the operator back. Before the lapse, it can extend the run. It pays at least one epoch ([§ Top-ups from another caller](#top-ups-from-another-caller)).
- A lapse ends the operator's floor. The next join takes the live `minDeclaredMbps`.

The CLI warns when the deposit covers fewer than 4 epochs, and `decdn node deposit fund` funds 26 epochs by default ([ADR 019 § Phase 2](019-node-onboarding.md#phase-2--on-chain-setup)).

### The floor

Every operator pays for at least a floor capacity.

- **`minDeclaredMbps`.** Governance sets it with `setMinDeclaredMbps` within [100, 1000] Mbps. The launch value is 100. The call is an ordinary proposal. It emits `MinDeclaredMbpsUpdated(oldValue, newValue)`.
- **`floor(op)` is fixed at join.** A join sets `floor(op)` to the live `minDeclaredMbps`.
- **A raise reaches only new runs.** No participating operator's `d`, burn or deposit coverage changes when governance raises `minDeclaredMbps`.
- **A cut reaches an operator at its next `declareMbps`.** During a run, `declareMbps` sets `floor(op) = min(floor(op), minDeclaredMbps)`. A repeat of the same declaration is enough. The new `d` applies from the next epoch.
- **This keeps `d` constant between the operator's own transactions.**
- **End of the floor.** A lapse, an early end or a deregistration clears the floor. `migrate` carries it.
- **Views.** `floorMbps(op)` returns the floor of the current run, or 0 without a run. `effectiveMbps(op)` returns `max(declaredMbps, floor)` during a run, and `max(declaredMbps, minDeclaredMbps)` without one, which is what a join would take. `declaredMbps(op)` returns the declared capacity.
- **Ceiling.** `declareMbps` reverts `DeclaredMbpsTooHigh` above `MAX_DECLARED_MBPS` = 1,000,000 Mbps (1 Tbps).

### k

`k` is the burn share of TOKEN supply per Mbps per epoch. It has 18 decimals and is always above 0, so participation is never free. The constructor takes the launch `k` ([ADR 016 § Deployment Order and Initialization Dependencies](016-contract-interactions.md#deployment-order-and-initialization-dependencies)).

`scaleK(bps, epoch)` is the only setter. Only `GOVERNANCE_ROLE` (the Timelock) calls it.

- **Relative.** The new value is `k × bps / 10_000`.
- **Epoch-bound.** The call reverts `WrongEpoch` unless `epoch` is the current epoch. A queued step that is no longer needed can never execute in a later epoch.
- **Step limit.** The result must be within 50% to 120% of `k` at the start of the current epoch, and above 0. Otherwise the call reverts `KStepOutOfBounds`. The limit is measured from the epoch's starting `k`, so overlapping steps in one epoch share one limit.
- **Next epoch.** The call appends the current epoch at the old `k` first. A charge already made never changes.
- **Event.** `KScaled(epoch, oldK, newK)`.
- **No fixed range.** TOKEN's price can move by orders of magnitude, and `k` must follow it. The step limit keeps the seat price smooth instead. Lowering `k` tenfold takes 4 epochs. Raising it tenfold takes 13 epochs.

A governance proposal takes about 10 days from submission to execution ([ADR 009 § Production: Operator-Weighted DAO Governance](009-governance.md#production-operator-weighted-dao-governance)). This is longer than an epoch, so steps overlap. A step that reverts stays queued in the Timelock, and the canceller multisig can cancel it ([ADR 009 § Canceller](009-governance.md#canceller)).

An operator's cost per Mbps per epoch in USDC is `k × totalSupply × price`. Governance moves `k` to hold this cost near an off-chain target. The protocol reads no price. It never buys, sells or holds TOKEN on its own account.

### Origins

An origin registers and claims its NodeId with `registerNode`, like any operator ([ADR 016 § Node registry](016-contract-interactions.md#node-registry)). Registration needs no deposit. Participation is optional for an origin. An origin that does not participate burns nothing.

- A vetted publisher seats the origin in `OriginAssignment` for its own namespaces. `addOrigin` and `pruneInactiveOrigin` check `isRegistered` ([ADR 011 § Contract: OriginAssignment](011-content-takedown.md#contract-originassignment)).
- An origin signs origin attestations for the namespaces that seat it, appears in their origin directory and serves their content. Nodes pay it like any node ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). A client asks and pays an origin that does not participate only when no participating node serves the content ([ADR 012 § Origin fallback](012-client.md#origin-fallback)), or when the user pins that origin.
- `getParticipatingNodes` lists an origin only while the origin participates. Nodes read the row of each seated origin by its address ([ADR 019 § Chain state reads](019-node-onboarding.md#chain-state-reads)).
- An origin that does not participate holds no routing-table slot, is not a STORE holder and holds no vote weight.
- An origin that does not participate sends no DHT upkeep traffic: no self-lookup, no `BatchStore` and no bucket refresh. It still looks up content on a cache miss. It starts the upkeep traffic when it participates, and stops it when it leaves the set ([ADR 022 § Bootstrap](022-content-discovery.md#bootstrap)).
- One node can have both roles. An origin that funds its own deposit participates like any operator and keeps its seats. A `fund` from another caller never makes a registered origin participate. A deposit that covers one epoch when the origin registers starts a run, whoever funded it. The origin ends that run when it withdraws the deposit.

### What participation gates

Participation gates two things:

- **DHT admission.** Only participating operators enter the routing table, take K-closest placement, answer `FIND_NODE` and hold STORE records. The node's registry projection reads participation at each epoch boundary and follows `NodeIdBound`. The set holds each NodeId that at least one participating operator claims ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)). A NodeId therefore enters the DHT for the burn of one participating claimant ([ADR 016 § NodeId claims](016-contract-interactions.md#nodeid-claims)).
- **Vote weight.** `DecdnGovernor` counts `declaredMbpsAtEpoch(operator, e)` only while `isParticipating(operator, e)` is true for the last elapsed epoch `e`. It ramps each unit of capacity over the time the operator paid for it, from no earlier than `participatingSince` ([ADR 036 § Behaviors that follow from the formula](036-capacity-voting-weight.md#behaviors-that-follow-from-the-formula)).

Participation does not gate these:

- **Payment.** A client pays any node it reaches. Payment stays content-agnostic ([ADR 003](003-payments.md#adr-003-payment-model)).
- **Origin attestation.** The verifier admits a signer that is registered and seated.
- **Traffic.** A requester orders holders by its own RTT, price and local reputation measurements. Declared capacity plays no part. A higher declaration buys only more vote weight.

### NodeId bind epoch

The registry records the epoch each operator's current NodeId was bound. `registerNode` with a new NodeId and `bindNodeId` with a new NodeId set it. `migrate` carries it. `NodeIdBound(ethAddress, nodeId, boundEpoch)` carries it, and `nodeIdBoundEpoch(op)` returns it.

A node may use `participatingSince` and the bind epoch in its own admission policy. For example, it may wait before it admits a newly bound NodeId to its routing table. The protocol requires no wait.

### Migrate

`migrate(newAddress, acceptance)` rotates an EOA operator's Ethereum key ([ADR 016 § Operator keys and rotation](016-contract-interactions.md#operator-keys-and-rotation)). It moves the registration, NodeId, deposit, declaration, floor and bind epoch to `newAddress`.

- **Caller.** The caller must hold a registered node.
- **Target.** `newAddress` has never registered, claims no NodeId and did not migrate away. Otherwise the call reverts `MigrationTargetUsed`. A deposit that `newAddress` already holds joins the moved deposit, so a `fund` to the target cannot block the move.
- **Acceptance.** `acceptance` is `newAddress`'s signature, EOA or ERC-1271, over `migrationDigest(from, newAddress)`. The digest is the EIP-191 personal-message hash of `keccak256(abi.encode(tag, chainId, registry, from, newAddress, currentTermsHash))`. The signature accepts the move and the current operator terms ([ADR 019 § Operator Safety Obligations](019-node-onboarding.md#operator-safety-obligations)).
- **Settlement.** The call settles the caller first. A run in progress carries over, but tenure restarts in the current epoch. A run that starts next epoch keeps its start.
- **Capacity.** `newAddress` holds no capacity in the current epoch. A run in progress gives `newAddress` the moved declaration from the next epoch. A run that has not started gives it from the run's first epoch. An operator with no run gets it when `newAddress` joins. The network capacity total does not change. One epoch's burn buys one epoch's vote weight, however often the operator moves.
- **The old address.** `migratedTo(from)` records the new address. The old address can never register, be funded, declare, claim a NodeId, or migrate again.
- **Origin seats.** `migrate` does not change `OriginAssignment`. A seat stays on the old address until any caller sends `OriginAssignment.pruneInactiveOrigin(namespaceId, from)`, or until the publisher seats the new address with `addOrigin`, which removes the old seat. The prune reads `migratedTo` and moves the seat to the registered end of the chain, when that address is not seated ([ADR 011 § Contract: OriginAssignment](011-content-takedown.md#contract-originassignment)).
- **Events.** `Migrated(from, to)`, `NodeIdBound(to, nodeId, boundEpoch)` and `TermsAccepted`.

### Pause

`PAUSER_ROLE` (the emergency multisig, [ADR 009 § Emergency Multisig](009-governance.md#emergency-multisig)) pauses `registerNode`, a `declareMbps` that raises the declared capacity, `bindNodeId`, `migrate`, `updateMultiaddrs` and `updateRegion`. A pause never blocks `fund`, `withdraw`, `rejoin`, `deregisterNode` or a `declareMbps` that keeps or lowers the declared capacity. The burn runs during a pause, so an operator can always cut what it pays. No operator lapses or loses tenure because of a pause.

### Beta TOKEN

The closed beta runs the production contracts with `BetaToken`, a TOKEN that has no value. `OperatorRegistry` takes its token in the constructor, so the beta and production run the same registry bytecode.

- **Supply.** `BetaToken` mints 1,000,000,000 tokens once, in its constructor, to the distributor. The supply equals production TOKEN's, so `k` reads the same on both.
- **Transfers.** A transfer passes only from the distributor to a listed operator, from a listed operator to the registry, or from the registry to a listed operator. Burns pass. Every other transfer reverts `TransferNotAllowed`.
- **Setup.** The distributor lists operators with `setListed` and names the registry once with `setRegistry`. The distributor is the deployer.
- **Funding on the beta.** `fund` stays permissionless in the registry, but the token admits a transfer into the registry only from a listed operator.
- **Distribution.** The distributor sends each listed operator one budget for a 100 Mbps seat over a fixed number of epochs, plus a buffer. There are no top-ups.

### Parameters

Governance cannot move a contract bound.

| Parameter | Contract | Launch value | Bounds |
| --- | --- | --- | --- |
| Epoch length | `OperatorRegistry` | 7 days | Constant |
| `k` | `OperatorRegistry` | `LAUNCH_K` (deploy input) | Above 0. Per epoch, 50% to 120% of `k` at the epoch start, through `scaleK(bps, epoch)` in the current epoch. No fixed range. |
| `minDeclaredMbps` | `OperatorRegistry` | 100 Mbps | [100, 1000] Mbps. A raise reaches new runs only. |
| `MAX_DECLARED_MBPS` | `OperatorRegistry` | 1,000,000 Mbps | Constant |
| Join threshold | `OperatorRegistry` | One epoch at the current rate | Constant |
| Smallest top-up from another caller | `OperatorRegistry` | One epoch at the current rate | Constant |
| `operatorBps` | `PaymentPool` | 9000 | Immutable per pool ([ADR 026 § Fee split](026-tokenomics.md#fee-split)) |

[ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics) lists every tunable parameter of the contract set.

## Consequences

### Positive

- **Each identity has a price.** Each participating identity pays for at least its floor, every epoch. Splitting one operator into many never costs less than one identity at the same capacity.
- **TOKEN is consumed by use.** The registry burns what it charges. An operator holds nothing from a used epoch that it can sell or redeem.
- **The charge does not follow traffic.** An operator pays for the capacity it declares, busy or idle. Over-declaring wins no traffic, so the burn never becomes a bid for traffic.
- **Exits are clean.** The unused deposit is always withdrawable, also during a pause.
- **Small state.** Participation is one run per operator and one index entry per epoch. Views need no transaction.
- **Origins cost publishers no TOKEN.** A publisher brings demand and supply to the network without a TOKEN purchase.

### Negative

- **Operators must hold TOKEN.** Each operator buys TOKEN on the market before it participates.
- **The seat price in USDC follows TOKEN's price.** Governance corrects it with `k` steps, within the step limit and with the proposal delay.
- **Catch-up gas.** The first call in an epoch pays to append every skipped epoch.
- **Above the floor, splitting is free.** An operator that serves more than the per-operator vote cap can split into several identities at the same total burn.

## Cross-ADR Impact

- **[ADR 003: Payment Model](003-payments.md#adr-003-payment-model):** `OperatorRegistry` holds the node registry. Payment is not gated by participation.
- **[ADR 009: Governance Model](009-governance.md#adr-009-governance-model):** `scaleK` and `setMinDeclaredMbps` are ordinary proposals. The canceller multisig can cancel a queued `k` step that would revert.
- **[ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model):** Carries the `OperatorRegistry` surface, the NodeId claim rules, the deployment order and the tunable-economics rows for `k` and `minDeclaredMbps`.
- **[ADR 019: Node Onboarding](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow):** An operator declares capacity, funds its deposit and registers. An origin registers with no deposit.
- **[ADR 022: Content Discovery](022-content-discovery.md#adr-022--content-discovery-at-scale):** DHT admission follows participation per epoch.
- **[ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics):** TOKEN's one protocol use is the burn.
- **[ADR 036: Capacity Voting Weight](036-capacity-voting-weight.md#adr-036-capacity-voting-weight):** Weight only while participating, the weight from `declaredMbpsAtEpoch`, the total from `totalDeclaredMbpsAtEpoch`, and the start of the run from `participatingSince`. Each unit of capacity ramps over the time the operator paid for it.
