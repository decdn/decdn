# ADR 036: Capacity Voting Weight

**Status:** Accepted

## Context

DAO vote weight must come from something the chain can verify. The chain cannot verify that an operator served bytes. A client and an operator can be the same party. An operator that routes USDC through its own payment pool pays the same fee as a direct deposit. A weight that credits bytes therefore cannot be made honest.

The chain can verify two facts. An operator holds a run of participation, and an operator pays the capacity burn for the capacity it declares ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)). Each epoch an operator burns `d × k × supply` TOKEN, where `d = max(declaredMbps, floor)`. Vote weight is the capacity that the operator pays this burn for.

The weight rules touch only governance. Payment-pool mechanics ([ADR 003](003-payments.md#adr-003-payment-model)) and the fee split ([ADR 026 § Fee split](026-tokenomics.md#fee-split)) give no input to weight. `OperatorRegistry` is the source of participation, of the per-epoch paid capacity `declaredMbpsAtEpoch`, of the network capacity sum `totalDeclaredMbpsAtEpoch`, and of `participatingSince` for the age ramp ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)).

## Decision

DAO vote weight is the capacity an operator pays to burn for, capped by a share of the network, and multiplied by the tenure ramp.

### Formula

```
vote_weight(op, t) = min(own, shareCap) × age_ramp(op, t)

e        = endEpoch(t)                                              // last fully elapsed epoch
own      = isParticipating(op, e) ? declaredMbpsAtEpoch(op, e) × 1_000_000 : 0     // bit/s
total    = totalDeclaredMbpsAtEpoch(e) × 1_000_000                  // bit/s
others   = total − own
shareCap = others × voteCapBps / (10_000 − voteCapBps)

age_ramp(op, t) = participatingSince(op) == 0 ? 0 : min(
    (t − participatingSince(op) × epochLength) / (age_ramp_months × seconds_per_month),
    1.0
)

epoch(t)    = uint64(t / epochLength)                  // epochLength = 1 week, immutable
endEpoch(t) = epoch(t) == 0 ? ∅ : epoch(t) − 1         // ∅ ⇒ weight 0
```

Where `t` is the OpenZeppelin Governor timepoint (timestamp clock per ERC-6372, consistent with [ADR 009 § Production](009-governance.md#production-operator-weighted-dao-governance)).

The formula has no window, no byte counter and no `FeeRouter` input.

- `declaredMbpsAtEpoch(op, e)` returns `d(op)` as it stood when epoch `e` began. A declaration takes effect from the epoch after it, so the weight of an epoch is the capacity the operator paid to burn for in that epoch ([ADR 042 § Next-epoch rules](042-participation-and-capacity-burn.md#next-epoch-rules)). A later `declareMbps` cannot raise the weight at a snapshot that has passed.
- `isParticipating(op, e)` gates the term. An operator that does not participate in `e` has weight 0.
- `totalDeclaredMbpsAtEpoch(e)` is the network sum of the capacity operators pay for in `e`.
- The share cap uses the capacity of the other operators. An operator's own capacity never raises its own cap. At the cap, the weight of an operator is exactly `voteCapBps` of (others + cap).

### Snapshot immutability

The read uses the last fully elapsed epoch. `OperatorRegistry` writes every capacity change for the next epoch, so a read for a past epoch never changes. Two voters that cast at different times see the same weight, the same quorum and the same threshold. The participation check and the `age_ramp` factor are the one exception: they read the live run, so the weight can only fall, and only when the operator's run of participation ends ([§ Behaviors that follow from the formula](#behaviors-that-follow-from-the-formula)). No action raises a counted weight after the snapshot.

One effect follows, bounded by one epoch (1 week). A declaration, a join or a leave in the current epoch counts for weight and for quorum when that epoch has elapsed.

### Behaviors that follow from the formula

- **Weight is bought with burned TOKEN.** An operator that wants more weight declares more capacity and burns for it every epoch. The burn is the whole price of weight.
- **A participating operator with no declaration above the floor has the floor as weight.** Every participating operator has at least `floor` Mbps of own capacity, so participation grants a small weight.
- **A fresh operator still ramps in over `age_ramp_months`.** `age_ramp` is the tenure defense. It limits how fast a new identity gains influence.
- **Tenure is the current run of participation.** This bullet is the one definition of tenure. Other ADRs link here.
  - *Start.* A run starts in the epoch after a join: `registerNode` with a deposit that covers one epoch, a `fund` that a registered operator with no run sends to its own deposit, or `rejoin()` ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). `participatingSince(op)` returns its first epoch. The ramp starts at the first second of that epoch, `participatingSince(op) × epochLength`.
  - *Top-up.* A `fund` during a run changes nothing about tenure.
  - *End.* A lapse, `deregisterNode`, or a `reclaimNodeId` against the operator's registered NodeId ends the run. `participatingSince` then returns 0, and `age_ramp` is 0. A lapse is sticky: the next run starts only after the operator's own `fund` or `rejoin()`, and its ramp starts again from zero ([ADR 042 § Lapse](042-participation-and-capacity-burn.md#lapse)).
  - *Migration.* `migrate` carries the run to the new address, but tenure restarts in the current epoch ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)).
  - *Effect on past snapshots.* The Governor reads the live `participatingSince` and `isParticipating`, not a checkpoint. When a run ends, the capacity term and `age_ramp` are both 0 at every earlier snapshot. A new run gives `age_ramp` 0 for every timepoint before its start. The weight can only fall after the snapshot, and only when the operator's run ends.
  - *Why tenure needs continuous participation.* Each epoch of a run burns TOKEN. To age an address over the whole ramp, an operator pays the burn for at least its floor every epoch of the ramp. Pre-aging many addresses costs that burn for each of them.
- **The share cap is computed against the capacity total at the same epoch.** The cap applies before the multiplication by `age_ramp`.
- **`quorum(t)` and `proposalThreshold(t)` read `total`.** Quorum is 4% of `total` in votes for and abstain. A sensitive proposal needs votes for of 20% of `total`. The proposal threshold is 0.1% of `total`. The sum of all vote weights is at most `total`, so the quorum is never easier than a quorum against the true sum. The two are equal when no operator is above the cap and all operators are past `age_ramp_months` of tenure.

### The network capacity total

`OperatorRegistry` keeps `total` as an aggregate. It writes the aggregate for epoch `e + 1` when the capacity of any operator changes in epoch `e`. Five events change it:

- A join or a rejoin adds the operator's capacity.
- A declaration replaces the operator's old capacity with the new one.
- A leave removes the operator's capacity.
- A lapse removes the operator's capacity.
- A `migrate` moves the run and leaves the total unchanged.

A lapse counts only after someone settles the operator. `poke(operator)` is permissionless and settles the operator's charges through the current epoch. A lapse that the settlement finds ends the run, and the aggregate drops from the next epoch. An operator with no run settles nothing. A lapsed operator that nobody has poked stays in `total`. That error only raises the quorum, so it never lowers a threshold. The sum is therefore at least the sum of the participating operators' capacity. Each operator's own deposit pays the charge, so no party can raise `total` for free. A party that wants a lapsed operator out of `total` calls `poke` and pays only the gas. `poke(address[])` settles a batch in one call. Nodes have no incentive to settle a lapsed peer, and no node-side keeper does it. The foundation, or anyone, pokes lapsed operators in a batch.

### Sensitive proposals

A proposal is sensitive when it changes the fee recipient or who may act on the protocol ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)). The classification rules are:

- A call to the Timelock.
- A call to `DecdnGovernor`. This includes `setVoteCapBps`, because a lower cap lowers every capped vote but not the quorum ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)).
- A call to `setFeeRecipient`.
- A call to `grantRole`, `revokeRole` or `renounceRole`, with no exemption for any role.

A regional-body call on `ContentBlacklist` is a `FOUNDATION_ROLE` call. It is not in this list.

### Contracts and surface

The full Solidity surface is documented in [ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry) and [ADR 016 § Contract Inventory](016-contract-interactions.md#contract-inventory).

**`OperatorRegistry` reads the Governor uses:**

- `function declaredMbpsAtEpoch(address op, uint64 epoch) external view returns (uint256);`
- `function totalDeclaredMbpsAtEpoch(uint64 epoch) external view returns (uint256);`
- `function isParticipating(address op, uint64 epoch) external view returns (bool);`
- `function participatingSince(address op) external view returns (uint64);`
- `function poke(address operator) external;`
- `function poke(address[] calldata operators) external;`

**`DecdnGovernor._getVotes`** (pseudocode):

```solidity
function _getVotes(address op, uint256 timepoint, bytes memory) override returns (uint256) {
    uint64 cur = uint64(timepoint / EPOCH_LENGTH);
    if (cur == 0) return 0;                       // no elapsed epoch yet
    uint64 e = cur - 1;
    if (!operatorRegistry.isParticipating(op, e)) return 0;
    uint256 own    = operatorRegistry.declaredMbpsAtEpoch(op, e) * 1e6;
    uint256 total  = operatorRegistry.totalDeclaredMbpsAtEpoch(e) * 1e6;
    uint256 others = total > own ? total - own : 0;
    uint256 cap    = (others * voteCapBps) / (10_000 - voteCapBps);
    uint256 capped = own < cap ? own : cap;
    uint256 start  = operatorRegistry.participatingSince(op) * EPOCH_LENGTH; // 0 ⇒ ramp 0
    uint256 ramp   = ageRampScaled(start, timepoint, ageRampMonths);
    return (capped * ramp) / 1e18;
}
```

`quorum(t)` and `proposalThreshold(t)` return 0 before the first epoch elapses.

`IVotes`/IERC-5805 is not used. Voting weight comes from the registry's capacity history, not from per-account checkpoint structures, so `GovernorVotes` and `GovernorVotesQuorumFraction` are unused. `DecdnGovernor` takes the registry and the Timelock as constructor inputs and reads no other contract for weight.

`FeeRouter` is only the fee-recipient router ([ADR 016 § Contract: FeeRouter](016-contract-interactions.md#contract-feerouter)). It carries no weight state.

### Governable parameters with safety bounds

| Parameter           | Default | Min | Max  | Rationale |
| ------------------- | ------: | --: | ---: | --------- |
| `voteCapBps`        |   1000  | 100 | 1000 | Launches at the 10% ceiling and is decrease-only. Governance can lower it toward the 1% floor but never raise it, so the cap only ever decentralizes vote weight. A higher launch value keeps quorum reachable while the operator set is thin. The cap applies against the network capacity total |
| `age_ramp_months`   |      6  |   1 |   24 | Carry forward from [ADR 009](009-governance.md#governable-parameters-with-safety-bounds) and [ADR 026 § Governable parameters](026-tokenomics.md#governable-parameters-with-safety-bounds) |

The capacity burn parameters `k` and `minDeclaredMbps` set the price of weight ([ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters)).

## Threat Model

### Buying weight

Weight costs burned TOKEN. An attacker that wants weight `W` declares capacity `W`, participates for the whole ramp, and burns `d × k × supply` every epoch. Four limits bound how fast the attacker gains influence:

1. **Share cap (`voteCapBps`).** No operator counts more than `voteCapBps` of (others + own). The cap is sized from the other operators' capacity, so an operator's own declaration never raises its own cap. The cap launches at 10% and is decrease-only within `[1%, 10%]`. Lowering it toward 1% is the first tightening lever.
2. **`age_ramp`.** A new identity votes at a fraction of its capacity for the first `age_ramp_months` months. With the default of 6 months, day-1 weight is about 0.5% of full weight and week-1 weight is about 3%.
3. **Continuous burn.** The ramp counts only continuous participation. Each epoch of it burns TOKEN, so aging addresses in advance costs the burn for every address and every epoch.
4. **Splitting costs the same burn.** Above the floor, an operator that splits into several identities burns the same total. The share cap applies to each identity, so splitting lets one party hold more than one cap. Each identity pays its own `age_ramp` and its own floor.

### Blocking votes with non-voting capacity

Capacity that does not vote raises `total`. `total` sets the quorum, the sensitive quorum and the proposal threshold. A party that adds non-voting operators can try to block every vote.

Let `W` be the vote weight that counts toward quorum: for and abstain on an ordinary proposal, for only on a sensitive one. Let `T` be `total`. An ordinary proposal needs `W ≥ 4% × T`. A sensitive proposal needs `W ≥ 20% × T`. When each voter's weight equals its own capacity, `T = W + B`, where `B` is the capacity of the operators that do not vote. Then:

- An ordinary proposal fails when `B > 24 × W`. That is `W < 4% × (W + B)`.
- A sensitive proposal fails when `B > 4 × W`. That is `W < 20% × (W + B)`.

A share cap that cuts a voter's weight below its capacity lowers both bounds. Each unit of `B` costs the capacity burn every epoch, and each new identity must also pay its floor. A blocker therefore needs declared capacity of about 24 times the voters' weight for an ordinary vote, and about 4 times for a sensitive one. The blocker pays that burn for as long as the block lasts.

### Instant governance via join-then-declare

Defended by `age_ramp`. A fresh operator whose run starts at `t=0` and that declares a large capacity votes at `(t / (age_ramp_months × seconds_per_month))` of full weight for the first `age_ramp_months` months. Capacity declared late also counts only from the next epoch.

### Concentration

The share cap (`voteCapBps`, launch 10%) is the concentration defense. The cap launches at its 10% ceiling and is decrease-only within `[1%, 10%]`. Governance can tighten it if observed concentration warrants. It can never re-concentrate weight.

### Open facts

- **Weight follows paid capacity.** An operator with capacity that it pays for holds weight, whether or not it carries traffic.
- **A rich buyer can buy weight outright.** Any party that holds enough TOKEN can burn for capacity and hold weight up to the share cap per identity.
- **The capacity declaration is bounded only by its burn.** Nothing on the chain checks that declared capacity is real. The burn is the only limit.

## Consequences

### Positive

- **Weight comes from a fact the chain checks.** The registry records capacity and participation, so no off-chain claim enters a vote.
- **The sweep path moves only USDC.** `FeeRouter` and `CctpSweepReceiver` move USDC to the fee recipient and carry no weight data.
- **Weight is stable.** A declaration changes weight from the next epoch. A traffic week changes nothing. Governance proposers can rely on a slow-moving voting set.
- **Small contract surface.** One aggregate, one `poke`, and one weight read replace the byte counters and their parameters.

### Negative

- **Capacity is not delivery.** An operator that declares much and serves little holds weight, and that weight costs it the burn.
- **A lapsed operator stays in `total` until poked.** The error only raises quorum. Anyone can fix it with `poke`.
- **No on-chain aggregate vote-weight getter.** `total` is the capacity sum. The sum of capped and ramped weights has no contract read. Indexers compute it from the registry.
- **A registry replacement resets weight.** `epochLength` is constructor-immutable per [ADR 016 § No proxy deployment patterns](016-contract-interactions.md#no-proxy-deployment-patterns), so a replacement `OperatorRegistry` starts with empty capacity history. The Governor names its registry as an immutable.

### Risks

- **An operator with a large share holds the cap.** An operator that declares much capacity reaches the 10% cap. The cap applies the same way to every operator.
- **`age_ramp` delays a legitimate new operator.** A new operator votes at a fraction of its capacity for 6 months. This is the design intent.

## Cross-ADR Impact

- **[ADR 009: Governance Model](009-governance.md#adr-009-governance-model):** Production governance sources voting weight from this ADR's formula. Sensitive proposals follow the classification above.
- **[ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model):** The `DecdnGovernor` row reads `OperatorRegistry` for vote weight. The `FeeRouter` section carries only the fee-recipient router.
- **[ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics):** The Governance section states the `vote_weight` formula and points its `Voting source` row at this ADR.
- **[ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn):** Supplies participation per epoch, `declaredMbpsAtEpoch`, `totalDeclaredMbpsAtEpoch`, `poke` and `participatingSince`.

## References

- [ADR 003: Payment Model](003-payments.md#adr-003-payment-model)
- [ADR 009: Governance Model](009-governance.md#adr-009-governance-model)
- [ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model)
- [ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics)
- [ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)
