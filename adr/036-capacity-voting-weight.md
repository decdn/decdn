# ADR 036: Capacity Voting Weight

**Status:** Accepted

## Context

DAO vote weight must come from something the chain can verify. The chain cannot verify that an operator served bytes. A client and an operator can be the same party. An operator that routes USDC through its own payment pool pays the same fee as a direct deposit. A weight that credits bytes therefore cannot be made honest.

The chain can verify two facts. An operator holds a run of participation, and an operator pays the capacity burn for the capacity it declares ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)). Each epoch an operator burns `d × k × supply` TOKEN, where `d = max(declaredMbps, floor)`. Vote weight is the capacity that the operator pays this burn for.

The weight rules touch only governance. Payment-pool mechanics ([ADR 003](003-payments.md#adr-003-payment-model)) and the fee split ([ADR 026 § Fee split](026-tokenomics.md#fee-split)) give no input to weight. `OperatorRegistry` is the source of participation, of the per-epoch paid capacity `declaredMbpsAtEpoch`, of the network capacity sum `totalDeclaredMbpsAtEpoch`, and of `participatingSince`, the start of the run that the age ramp counts ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)).

## Decision

DAO vote weight is the capacity an operator pays to burn for, capped by a share of the network. Each unit of that capacity ramps over the time the operator paid for it.

### Formula

```
vote_weight(op, t) = participatingSince(op) == 0 ? 0 :
    Σ over epochs i:  min(paid(i), capped) × seconds(i) / horizon

capped   = min(own, shareCap)                                       // bit/s
e        = endEpoch(t)                                              // last fully elapsed epoch
own      = isParticipating(op, e) ? declaredMbpsAtEpoch(op, e) × 1_000_000 : 0     // bit/s
total    = totalDeclaredMbpsAtEpoch(e) × 1_000_000                  // bit/s
others   = total − own
shareCap = others × voteCapBps / (10_000 − voteCapBps)

paid(i)    = declaredMbpsAtEpoch(op, i) × 1_000_000                 // bit/s
horizon    = age_ramp_months × seconds_per_month
from       = max(participatingSince(op) × epochLength, t − horizon)
seconds(i) = the seconds of epoch i inside [from, t)

epoch(t)    = uint64(t / epochLength)                  // epochLength = 1 week, immutable
endEpoch(t) = epoch(t) == 0 ? ∅ : epoch(t) − 1         // ∅ ⇒ weight 0
```

Where `t` is the OpenZeppelin Governor timepoint (timestamp clock per ERC-6372, consistent with [ADR 009 § Production](009-governance.md#production-operator-weighted-dao-governance)).

`age_ramp` is the name of this ramp here and in other ADRs. When the operator paid for at least `capped` in every epoch since `from`, the weight is `capped × min((t − participatingSince(op) × epochLength) / horizon, 1.0)`.

The formula has no byte counter and no `FeeRouter` input.

- `declaredMbpsAtEpoch(op, e)` returns `d(op)` as it stood when epoch `e` began. A declaration takes effect from the epoch after it, so the weight of an epoch is the capacity the operator paid to burn for in that epoch ([ADR 042 § Next-epoch rules](042-participation-and-capacity-burn.md#next-epoch-rules)). A later `declareMbps` cannot raise the weight at a snapshot that has passed.
- `isParticipating(op, e)` gates the term. An operator that does not participate in `e` has weight 0.
- `paid(i)` is the capacity the operator paid for in epoch `i` of its run. Capacity that the operator adds ramps from the first epoch it pays for it, at the pace of a new operator's capacity.
- Each epoch counts at most `capped`. One epoch of much larger capacity cannot shorten the ramp of the capacity that counts.
- `totalDeclaredMbpsAtEpoch(e)` is the network sum of the capacity operators pay for in `e`.
- The share cap uses the capacity of the other operators. An operator's own capacity never raises its own cap. At the cap, the weight of an operator is exactly `voteCapBps` of (others + cap).

### Snapshot immutability

`own` and `total` use the last fully elapsed epoch. The ramp reads the epochs up to and including the epoch of `t`. `OperatorRegistry` writes every capacity change for the next epoch, so the capacity of an epoch is final when the epoch begins. Two voters that cast at different times see the same weight, the same quorum and the same threshold. The participation check and the start of the run are the one exception: they read the live run, so the weight can only fall, and only when the operator's run of participation ends ([§ Behaviors that follow from the formula](#behaviors-that-follow-from-the-formula)). No action raises a counted weight after the snapshot.

One effect follows, bounded by two epochs (2 weeks). A declaration or a join in the current epoch takes effect in the next epoch. It counts for `own` and for quorum when that next epoch has elapsed. A leave sets the operator's weight to 0 at once. It lowers the quorum when the next epoch has elapsed.

### Behaviors that follow from the formula

- **Weight is bought with burned TOKEN.** An operator that wants more weight declares more capacity and burns for it every epoch. The burn is the whole price of weight.
- **A participating operator with no declaration above the floor has the floor as weight.** Every participating operator has at least `floor` Mbps of own capacity, so participation grants a small weight.
- **A fresh operator still ramps in over `age_ramp_months`.** `age_ramp` is the tenure defense. It limits how fast a new identity gains influence.
- **Added capacity ramps in too.** An operator with a full ramp at 100 Mbps that raises to 1,000 Mbps keeps the full weight of the 100 Mbps. The added 900 Mbps ramps over `age_ramp_months`, like the capacity of a new operator.
- **A cut keeps the ramp of the capacity that stays.** Capacity that an operator cuts and later restores loses only the epochs of the cut.
- **Tenure is the current run of participation.** This bullet is the one definition of tenure. Other ADRs link here.
  - *Start.* A run starts in the epoch after a join: `registerNode` with a deposit that covers one epoch, a `fund` that a registered operator with no run sends to its own deposit, or `rejoin()` ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). `participatingSince(op)` returns its first epoch. The ramp starts no earlier than the first second of that epoch, `participatingSince(op) × epochLength`.
  - *Top-up.* A `fund` during a run changes nothing about tenure.
  - *End.* A lapse or `deregisterNode` ends the run. A `withdraw` that leaves the deposit short of the next epoch also ends the run in the same call: a started run lapses, and a run that has not started ends early. `participatingSince` then returns 0, and the weight is 0. A lapse is sticky: the next run starts only after the operator's own `fund` or `rejoin()`, and its ramp starts again from zero ([ADR 042 § Lapse](042-participation-and-capacity-burn.md#lapse)).
  - *Migration.* `migrate` carries the run to the new address, but tenure restarts in the current epoch. The new address holds no capacity in that epoch, so its ramp counts from the next one ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)).
  - *Effect on past snapshots.* The Governor reads the live `participatingSince` and `isParticipating`, not a checkpoint. When a run ends, the weight is 0 at every earlier snapshot. A new run gives weight 0 for every timepoint before its start. The weight can only fall after the snapshot, and only when the operator's run ends.
  - *Why tenure needs continuous participation.* Each epoch of a run burns TOKEN. To age capacity over the whole ramp, an operator pays the burn for all of it in every epoch of the ramp. An address aged at the floor has a full ramp for the floor only.
- **The share cap is computed against the capacity total at the same epoch.** The cap applies before `age_ramp`: it bounds the capacity that each epoch counts.
- **`quorum(t)` and `proposalThreshold(t)` read `total`.** Quorum is 4% of `total` in votes for and abstain. A sensitive proposal needs votes for of 20% of `total`. The proposal threshold is 0.1% of `total`. The sum of all vote weights is at most `total`, so the quorum is never easier than a quorum against the true sum. The two are equal when no operator is above the cap and every operator paid for at least its present capacity through the last `age_ramp_months`.

### The network capacity total

`total` is the registry's network capacity aggregate, `totalDeclaredMbpsAtEpoch` ([ADR 042 § The capacity total](042-participation-and-capacity-burn.md#the-capacity-total)). A lapsed operator that nobody has poked stays in `total`. That error only raises the quorum, so it never lowers a threshold, and anyone removes it with `poke` for the gas.

`quorum(t)` and `proposalThreshold(t)` return 0 before the first epoch elapses. `DecdnGovernor` reads weight from `OperatorRegistry` only, through the views in [ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry). It uses no `IVotes` source.

A cut to `voteCapBps` is a sensitive proposal, because a lower cap lowers every capped vote but not the quorum ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)).

### Governable parameters with safety bounds

`voteCapBps` (launch 1000, bounds [100, 1000]) and `age_ramp_months` (launch 6, bounds [1, 24]) are the weight parameters ([ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics)). `voteCapBps` is decrease-only, so the cap only ever decentralizes vote weight, and launching at the 10% ceiling keeps quorum reachable while the operator set is thin. [ADR 009 § Governable Parameters with Safety Bounds](009-governance.md#governable-parameters-with-safety-bounds) gives the rationale for each bound. The capacity burn parameters `k` and `minDeclaredMbps` set the price of weight ([ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters)).

## Threat Model

### Buying weight

Weight costs burned TOKEN. The cheapest declaration for weight `W` is capacity `W`, kept for the whole ramp, with a burn of `d × k × supply` every epoch.

An attacker can also trade capacity for time. Capacity `C`, up to the share cap, that a new operator holds for a fraction `f` of the ramp has weight `C × f`. The attacker can therefore declare more than `W` and vote before the ramp ends. The total burn is about the same, and the attacker pays it in less time. New capacity alone still needs time, because its weight is at most `f × total`. It cannot reach the sensitive quorum of 20% of `total` before 20% of the ramp has elapsed. With the default of 6 months, that is 36 days. It cannot reach the ordinary quorum of 4% before 4% of the ramp has elapsed.

Four limits bound how fast the attacker gains influence:

1. **Share cap (`voteCapBps`).** No operator counts more than `voteCapBps` of (others + own). The cap is sized from the other operators' capacity, so an operator's own declaration never raises its own cap. The cap launches at 10% and is decrease-only within `[1%, 10%]`. Lowering it toward 1% is the first tightening lever.
2. **`age_ramp`.** New capacity votes at a fraction of its size for the first `age_ramp_months` months, on a new identity and on an old one. With the default of 6 months, new capacity has no weight in its first epoch. It has about 4% of its full weight when that epoch has elapsed.
3. **Continuous burn.** The ramp counts only capacity that the operator paid for during continuous participation. Aging addresses in advance costs the burn of the full capacity, for every address and every epoch.
4. **Splitting costs the same burn.** Above the floor, an operator that splits into several identities burns the same total. The share cap applies to each identity, so splitting lets one party hold more than one cap. Each identity has its own `age_ramp` and pays its own floor.

### Blocking votes with non-voting capacity

Capacity that does not vote raises `total`. `total` sets the quorum, the sensitive quorum and the proposal threshold. A party that adds non-voting operators can try to block every vote.

Let `W` be the vote weight that counts toward quorum: for and abstain on an ordinary proposal, for only on a sensitive one. Let `T` be `total`. An ordinary proposal needs `W ≥ 4% × T`. A sensitive proposal needs `W ≥ 20% × T`. When each voter's weight equals its own capacity, `T = W + B`, where `B` is the capacity of the operators that do not vote. Then:

- An ordinary proposal fails when `B > 24 × W`. That is `W < 4% × (W + B)`.
- A sensitive proposal fails when `B > 4 × W`. That is `W < 20% × (W + B)`.

A share cap that cuts a voter's weight below its capacity lowers both bounds. Each unit of `B` costs the capacity burn every epoch, and each new identity must also pay its floor. A blocker therefore needs declared capacity of about 24 times the voters' weight for an ordinary vote, and about 4 times for a sensitive one. The blocker pays at least half that burn for as long as the block lasts. A deposit that pays exactly one epoch lapses at the next epoch. The capacity stays in `total` for that next epoch, because a settlement takes it out only from the epoch after ([ADR 042 § The capacity total](042-participation-and-capacity-burn.md#the-capacity-total)). A `fund` in the lapsed epoch starts a new run from the epoch after. So the blocker pays for every second epoch, and its capacity counts in every epoch.

### Instant governance via join-then-declare

Defended by `age_ramp`. A fresh operator whose run starts at `t=0` and that declares a large capacity votes at `(t / (age_ramp_months × seconds_per_month))` of full weight for the first `age_ramp_months` months. The weight is 0 until the first epoch of the run has elapsed. Capacity that an operator declares later takes effect from the next epoch and ramps from that epoch, so an old run gives it no head start.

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
- **Weight is stable.** A raise changes weight gradually. The first change comes when the epoch after the declaration has elapsed. A traffic week changes nothing. Governance proposers can rely on a slow-moving voting set.
- **Small contract surface.** One aggregate, one `poke`, and one weight read.

### Negative

- **Capacity is not delivery.** An operator that declares much and serves little holds weight, and that weight costs it the burn.
- **A lapsed operator stays in `total` until poked.** The error only raises quorum. Anyone can fix it with `poke`.
- **A vote costs more gas with a longer ramp.** The Governor reads the capacity of each epoch in the ramp window, at most 104 epochs at the 24-month bound. Only the operator's own joins, declarations and migrations add to its capacity history, so no other party can raise the cost of its vote.
- **No on-chain aggregate vote-weight getter.** `total` is the capacity sum. The sum of capped and ramped weights has no contract read. Indexers compute it from the registry.
- **A registry replacement resets weight.** `epochLength` is constructor-immutable per [ADR 016 § No proxy deployment patterns](016-contract-interactions.md#no-proxy-deployment-patterns), so a replacement `OperatorRegistry` starts with empty capacity history. The Governor names its registry as an immutable.

### Risks

- **An operator with a large share holds the cap.** An operator that declares much capacity reaches the 10% cap. The cap applies the same way to every operator.
- **`age_ramp` delays legitimate new capacity.** A new operator, and the added capacity of an operator that grows, votes at a fraction of that capacity for 6 months. This is the design intent.

## Cross-ADR Impact

- **[ADR 009: Governance Model](009-governance.md#adr-009-governance-model):** Production governance sources voting weight from this ADR's formula. It classifies sensitive proposals ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)).
- **[ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model):** The `DecdnGovernor` row reads `OperatorRegistry` for vote weight. The `FeeRouter` section carries only the fee-recipient router.
- **[ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics):** The Governance section states operator-only voting and links here for the formula.
- **[ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn):** Supplies participation per epoch, `declaredMbpsAtEpoch`, `totalDeclaredMbpsAtEpoch`, `poke` and `participatingSince`.

## References

- [ADR 003: Payment Model](003-payments.md#adr-003-payment-model)
- [ADR 009: Governance Model](009-governance.md#adr-009-governance-model)
- [ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model)
- [ADR 026: Tokenomics](026-tokenomics.md#adr-026-tokenomics)
- [ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)
