# ADR 036: Served-Bytes Voting Weight

**Status:** Accepted

## Vote window

The vote window ends at the **last fully-elapsed epoch** as of the proposal-snapshot timepoint — `endEpoch(t) = epoch(t) == 0 ? ∅ : epoch(t) - 1` (the `∅` epoch-0 case ⇒ empty window ⇒ weight 0; see § Formula) — rather than at `epoch(t)`, the in-progress epoch. `FeeRouter` only ever increments the epoch of the sweep's arrival block, so an in-progress epoch's tally keeps changing after a proposal snapshot. Reading it in `_getVotes`/`quorum`/`proposalThreshold` violates the OpenZeppelin `Governor` snapshot invariant (weight must be immutable after the snapshot): an operator could sweep bytes mid-vote and raise its own already-counted weight, and two voters casting at different times would see different totals/quorum. Counting only elapsed epochs — whose buckets are immutable forever — keeps voting deterministic with no change to `FeeRouter`. The served-bytes term and the quorum denominator are immutable after the snapshot. The `age_ramp` factor has one exception: it can only fall, and only when the operator's run of participation ends ([§ Behaviors that follow from the formula](#behaviors-that-follow-from-the-formula)). No action raises a counted weight after the snapshot.

One effect follows, bounded by one epoch (≤ 1 week):

- **Served-byte / quorum lag.** The current in-progress epoch's bytes are excluded from vote weight and from the quorum denominator until that epoch elapses.

## Context

Declared capacity (`OperatorRegistry.declaredMbps`) is operator-asserted and only loosely tied to actual delivery. If vote weight followed it, an operator that declares much and serves little would carry weight that does not reflect its contribution. If vote weight followed delivered bytes alone, an operator could inflate its weight by self-dealing byte volume (serving traffic to accounts it controls) far beyond the capacity it pays to burn for. Delivered bytes therefore drive vote weight, and declared capacity caps it per epoch.

Served bytes arrive at the governance-chain `FeeRouter` as the bytes feed in the hook data of each sweep ([ADR 016 § Contract: FeeRouter](016-contract-interactions.md#contract-feerouter)). The router writes `bytesPerEpoch[operator][epoch]` from it when the sweep comes from a known `PaymentPool` deployment. An operator's direct `deposit` also writes the operator's own counter. This counter is the canonical voting-weight source.

The weight rules touch only governance. Payment-pool mechanics ([ADR 003](003-payments.md#adr-003-payment-model)), the fee split ([ADR 026 § Fee split](026-tokenomics.md#fee-split)) and the capacity burn ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)) are defined elsewhere. `OperatorRegistry` is the source of participation, of the per-epoch paid capacity `declaredMbpsAtEpoch`, and of `participatingSince` for the age ramp ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)).

## Decision

DAO vote weight is the trailing-window sum of an operator's served bytes, multiplied by the existing tenure ramp, with the existing per-operator cap applied against the bytes-weighted total.

### Formula

```
vote_weight(op, t) = min(
    capped_served_window(op, t),
    voteCapBps × others_bytes_window(op, t) / (10_000 − voteCapBps)
) × age_ramp(op, t)

others_bytes_window(op, t) = total_bytes_window(t) − Σ_{a ∈ chain(op)} Σ_{e = endEpoch(t)-N+1 .. endEpoch(t)} FeeRouter.bytesPerEpoch[a][e]

chain(op) = op and every address reached by repeated OperatorRegistry.migratedFrom reads from op

capped_served_window(op, t) = Σ_{e = endEpoch(t)-N+1 .. endEpoch(t)} min(
    FeeRouter.bytesPerEpoch[op][e],
    OperatorRegistry.declaredMbpsAtEpoch(op, e) × epochLength × 125_000
)

total_bytes_window(t)      = Σ_{e = endEpoch(t)-N+1 .. endEpoch(t)} FeeRouter.totalBytesPerEpoch[e]

age_ramp(op, t) = participatingSince(op) == 0 ? 0 : min(
    (t - OperatorRegistry.participatingSince(op) × epochLength) / (age_ramp_months × seconds_per_month),
    1.0
)

epoch(t)    = uint64(t / EPOCH_LENGTH)                  // EPOCH_LENGTH = 1 week, immutable
endEpoch(t) = epoch(t) == 0 ? ∅ : epoch(t) - 1          // last fully-elapsed epoch; ∅ ⇒ weight 0
N           = windowEpochs                               // default 13 (~1 quarter)
```

Where `t` is the OpenZeppelin Governor timepoint (timestamp clock per ERC-6372, consistent with [ADR 009 § Production](009-governance.md#production-operator-weighted-dao-governance)).

Each epoch's counted bytes are capped at what the operator's paid capacity for that epoch could physically deliver. `declaredMbpsAtEpoch(op, e)` returns `d(op) = max(declaredMbps, floor)` as it stood when epoch `e` began: a per-operator history keyed by the epoch each value takes effect. A declaration takes effect from the epoch after it, so the clamp of an epoch is the capacity the operator paid to burn for in that epoch ([ADR 042 § Next-epoch rules](042-participation-and-capacity-burn.md#next-epoch-rules)). `125_000 = 1e6 / 8` converts megabits/s to bytes/s, so `declaredMbpsAtEpoch(op, e) × epochLength × 125_000` is the maximum bytes the paid capacity could deliver across the whole epoch. At the 100 Mbps launch floor this is about 7.6 TB per epoch. A later `declareMbps` cannot raise the cap for the current epoch or for epochs that have elapsed.

### Behaviors that follow from the formula

- **A participating operator with zero served bytes in the trailing window has zero vote.** Participation gates vote credit; it does not grant weight.
- **Declared capacity caps vote weight per epoch; it never grants weight.** An operator's counted bytes for epoch `e` cannot exceed what `declaredMbpsAtEpoch(op, e)` could physically deliver over that epoch. An epoch with no paid capacity (before the operator's first run, or the epoch an address receives a migration) contributes zero vote weight, however many bytes the operator served.
- **A fresh operator who serves heavily on day 1 still ramps in over `age_ramp_months`.** `age_ramp` is the tenure-buy-in defense; it stays defense-in-depth on top of bytes.
- **Five `FeeRouter` checks gate every deposit.** Each check blocks one failure. The whole deposit goes to the fee recipient in every case, so the USDC is never lost.
  - *Eligible source.* A sweep earns credit only if governance lists its `PaymentPool` deployment as a known pool for its adapter and CCTP source domain. A direct deposit credits only its caller. So no party can credit an operator with bytes that the operator did not redeem or deposit itself ([§ Third-party credit](#third-party-credit)).
  - *Participating at arrival.* The weight credit goes to the operator only if `OperatorRegistry.isParticipating(operator, epoch)` is true for the arrival epoch. Otherwise the credit is 0. An address that does not participate cannot raise the quorum total.
  - *USDC-backed credit.* `credit = min(bytes, amount × 1 MiB / deliveryFloor)`. `amount` is the USDC the deposit pays to the fee recipient. Bytes without USDC behind them earn no weight.
  - *Capacity clamp.* The credit for an operator in one epoch cannot exceed `OperatorRegistry.declaredMbpsAtEpoch(operator, epoch) × epochLength × 125_000` minus what `bytesPerEpoch[operator][epoch]` already holds. The clamp binds the operator's counter and the network total alike, so a byte that no paid capacity could carry enters neither. The total sets quorum, proposal threshold and every operator's share cap, so pumping it needs declared capacity, which needs burn. The eligible-source check also applies: only the operator itself or a known pool credits it. At 100 Mbps an operator credits at most about 7.6 TB per epoch; at 1 Gbps about 75 TB. The Governor applies the same per-epoch clamp from the same view.
  - *Arrival-epoch stamping.* The credit goes to the epoch of the arrival block (`block.timestamp / epochLength`). A late sweep never changes a closed epoch, so proposal snapshots stay immutable.
  - *Weight follows arrival, not service.* The router does not carry a credit to a later epoch. A sweep that arrives before the operator participates earns no weight. A sweep that arrives when the operator's room for that epoch is full earns only the room that is left. The USDC reaches the fee recipient in both cases. `PaymentPool.sweep` is permissionless, so the fee recipient can always collect the protocol share. A sweep from a pool that is not a known pool also pays the fee recipient and earns no weight. An operator that wants the weight sweeps its own pending share after its run starts. A third party that sweeps early gains nothing and pays the gas and the bridge fee.
- **A direct deposit restores weight after an empty window.** If no sweep arrives for `windowEpochs` epochs, every operator's weight decays to 0. Quorum and proposal threshold reach 0, but a proposal still needs more for-votes than against-votes. A participating operator restores its own weight with a direct `FeeRouter.deposit` on the governance chain, with no bridge and no traffic. The deposit credits only its caller. The checks above bound the credit: it is at most `amount × 1 MiB / deliveryFloor`, and the capacity clamp applies. The cost is the whole deposit, which goes to the fee recipient. The share cap sizes each operator's weight from the other operators' bytes, so at least two participating operators must deposit. The credit counts after its arrival epoch fully elapses.
- **Tenure is the current run of participation.** This bullet is the one definition of tenure. Other ADRs link here.
  - *Start.* A run starts in the epoch after a join: `registerNode` with a deposit that covers one epoch, a `fund` that a registered operator with no run sends to its own deposit, or `rejoin()` ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). `participatingSince(op)` returns its first epoch. The ramp starts at the first second of that epoch, `participatingSince(op) × epochLength`.
  - *Top-up.* A `fund` during a run changes nothing about tenure.
  - *End.* A lapse, `deregisterNode`, or a `reclaimNodeId` against the operator's registered NodeId ends the run. `participatingSince` then returns 0, and `age_ramp` is 0. A lapse is sticky: the next run starts only after the operator's own `fund` or `rejoin()`, and its ramp starts again from zero ([ADR 042 § Lapse](042-participation-and-capacity-burn.md#lapse)).
  - *Migration.* `migrate` carries the run to the new address, but tenure restarts in the current epoch ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)). `FeeRouter` keeps the old address's bytes under that address. They stay in the window total. They do not count toward the new address's served bytes. The share cap counts them as the new address's own bytes. So they never raise its cap. `OperatorRegistry.migratedFrom` links each migration target to its predecessor, and the cap walks the whole chain. Each link costs the operator a fresh address and an acceptance signature. Each link also restarts tenure, so `age_ramp` starts again from zero. The gas of the walk falls only on reads of that operator's votes.
  - *Effect on past snapshots.* The Governor reads the live `participatingSince`, not a checkpoint. When a run ends, the operator's `age_ramp` is 0 at every earlier snapshot. A new run gives `age_ramp` 0 for every timepoint before its start. The served-bytes term stays immutable after the snapshot. The `age_ramp` factor can only fall, and only when the operator's run ends.
  - *Why tenure needs continuous participation.* Each epoch of a run burns TOKEN. To age an address over the whole ramp, an operator pays the burn for at least its floor every epoch of the ramp. Pre-aging many addresses costs that burn for each of them.
- **Per-operator cap is computed against the bytes-weighted total at the same timepoint**, not against any historical or capacity-derived total. The cap clamp applies pre-multiplication by `age_ramp`.
- **`quorum(t)` and `proposalThreshold(t)` use `FeeRouter.totalBytesInWindow(endEpoch(t), N)` as the denominator — an *upper-bound proxy* for `Σ_op vote_weight(op, t)`, not the exact sum.** The exact sum applies the per-operator cap and the `age_ramp` multiplier (both `≤ 1`), so `Σ_op vote_weight ≤ totalBytesInWindow` always. Calibrating quorum against the proxy is intentionally conservative — it makes quorum strictly harder to reach than against the true Σ — and avoids the gas of summing per-operator capped contributions on every `castVote`. The proxy is exact when no operator is above the cap and all operators are past `age_ramp_months` of tenure (the steady state).

### Contracts and surface

The full Solidity surface is documented in [ADR 016 § Contract: FeeRouter](016-contract-interactions.md#contract-feerouter) and [ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry). Highlights:

**Governance-chain `FeeRouter` counters:**

- `mapping(uint64 => uint256) totalBytesPerEpoch` — incremented on each sweep alongside the per-operator counter (one warm-slot SSTORE after the first sweep in the epoch).
- `function totalBytesPerEpoch(uint64 epoch) external view returns (uint256);` — public getter, mirrors the per-operator getter.
- `function bytesInWindow(address op, uint64 endEpoch, uint64 N) external view returns (uint256);` — O(N) trailing-sum helper.
- `function totalBytesInWindow(uint64 endEpoch, uint64 N) external view returns (uint256);` — global O(N) trailing-sum helper. Co-locating the loop with the storage keeps `windowEpochs` as a single governance-mutable source of truth and makes `_getVotes` a constant number of external calls.
- `uint64 public windowEpochs;` — storage; constructor takes `windowEpochsDefault`.
- `function setWindowEpochs(uint64 n) external;` — `GOVERNANCE_ROLE`, bounded `[4, 26]` (see [§ Governable parameters](#governable-parameters-with-safety-bounds)).

**`DecdnGovernor._getVotes`** (pseudocode):

```solidity
function _getVotes(address op, uint256 timepoint, bytes memory) override returns (uint256) {
    // endEpoch is the last fully-elapsed epoch; cur == 0 ⇒ no window yet.
    uint64 cur = uint64(timepoint / EPOCH_LENGTH);
    if (cur == 0) return 0;
    uint64 endEpoch = cur - 1;
    uint256 served = 0;
    for (uint64 e = endEpoch + 1 - windowEpochs; e <= endEpoch; e++) {
        uint256 epochCap = operatorRegistry.declaredMbpsAtEpoch(op, e) * EPOCH_LENGTH * 125_000;
        served += min(feeRouter.bytesPerEpoch(op, e), epochCap);
    }
    uint256 total  = feeRouter.totalBytesInWindow(endEpoch, windowEpochs);
    uint256 own    = feeRouter.bytesInWindow(op, endEpoch, windowEpochs);
    for (address p = operatorRegistry.migratedFrom(op); p != address(0); p = operatorRegistry.migratedFrom(p)) {
        own += feeRouter.bytesInWindow(p, endEpoch, windowEpochs);
    }
    uint256 others = total - own;
    uint256 cap    = (others * voteCapBps) / (10_000 - voteCapBps);
    uint256 capped = served < cap ? served : cap;
    uint256 start  = operatorRegistry.participatingSince(op) * EPOCH_LENGTH; // 0 ⇒ ramp 0
    uint256 ramp   = ageRampScaled(start, timepoint, ageRampMonths);
    return (capped * ramp) / 1e18;
}
```

`quorum(t)` and `proposalThreshold(t)` use `feeRouter.totalBytesInWindow(endEpoch(t), windowEpochs)` × 4% / 0.1% respectively (both return 0 before the first epoch elapses). The capped-and-ramped total weight (not raw bytes) is the strictly correct denominator, but is O(active_operators × N) to compute; the Governor uses the unramped total bytes as a tractable upper bound and accepts the resulting quorum / threshold conservativeness. The total holds no share cap, but `FeeRouter` clamps each operator's epoch bytes to its declared capacity before they enter it.

`OperatorRegistry` exposes no aggregate vote-weight getter. The Governor derives total voting weight from `FeeRouter` epoch accounting (`totalBytesInWindow`).

`IVotes`/IERC-5805 is not used: voting weight is derived from FeeRouter epoch accounting, not from per-account checkpoint structures, so `GovernorVotes` / `GovernorVotesQuorumFraction` are unused.

### Governable parameters with safety bounds

| Parameter           | Default | Min | Max  | Rationale |
| ------------------- | ------: | --: | ---: | --------- |
| `windowEpochs` (N)  |      13 |   4 |   26 | <4 (1 month) too reactive to single-burst wash-trading and statistically thin for small operators; >26 (6 months) lags actual operator-set composition and pushes `_getVotes` toward ~55K gas of cold SLOADs per voter per `castVote` |
| `deliveryFloor`     |       1 |   1 | 1000 | Net USDC micro-units per MB of weight, on the governance-chain `FeeRouter`. Prices each credited byte; see [§ Wash-trading as vote-buying](#wash-trading-as-vote-buying) |
| `voteCapBps`        |   1000  | 100 | 1000 | Launches at the 10% ceiling and is decrease-only: governance can lower it toward the 1% floor but never raise it, so the cap only ever decentralizes vote weight. A higher launch value keeps quorum reachable while the operator set is thin. Cap applied against bytes-weighted total |
| `age_ramp_months`   |      6  |   1 |   24 | Carry forward from [ADR 009](009-governance.md#governable-parameters-with-safety-bounds) and [ADR 026 § Governable parameters](026-tokenomics.md#governable-parameters-with-safety-bounds) |

Cross-parameter invariant (informational, not enforced at the contract layer): `windowEpochs ≤ age_ramp_months × 4.33` keeps the age-ramp horizon ≥ the bytes window. Enforcement at the contract layer would over-constrain governance flexibility and is not warranted; document the invariant and let governance honor it.

## Threat Model

### Wash-trading as vote-buying

Bytes-weighted voting is gameable by operators self-paying for delivery. An attacker who controls a client wallet pays themselves to serve bytes. The operator share returns to the attacker on the payment chain. The attacker's real cost is the service fee: the USDC that `FeeRouter` pays to the fee recipient on each sweep ([ADR 026 § Fee split](026-tokenomics.md#fee-split)). The attacker must also participate, so it pays the capacity burn for every epoch it wants credit in ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)).

The governance-chain `FeeRouter` enforces the deterrent in its credit formula, for every known pool and every direct deposit: `credit = min(bytes, amount × 1 MiB / deliveryFloor)`. Each credited byte costs at least `deliveryFloor` micro-units of fee. A sweep that carries more bytes than its fee pays for earns no extra weight. A pool with a low fee earns little weight. A pool that governance does not list earns no weight ([§ Third-party credit](#third-party-credit)).

**Attack cost to reach the 10% cap from zero.** Let `R` be the network-wide USDC revenue per epoch and `s` the fraction of each redemption that becomes service fee. An attacker holding `cap` share of the trailing-window bytes generates `R × cap × N` revenue across the window (assuming the attacker pays the *market* per-byte rate). Wash-trading cost is `s × R × cap × N` in attacker-paid USDC across the window, plus the burn. With the reference `operatorBps` of 9000, `s = 0.10`. At `R = $25K/week`, `cap = 10%`, `N = 13`: the attacker pays `0.10 × $25K × 0.10 × 13 ≈ $3,250` per quarter to hold full 10% vote.

This figure is an **upper bound on a naive attacker**. A cost-minimizing attacker pays at the `deliveryFloor` rate, not the market rate. Raising `deliveryFloor` toward the market rate raises the attack cost toward the figure above, at the price of constraining legitimate low-rate pricing. This is a governance trade-off.

Cost scales linearly with network revenue and with the cap. Defenses:

1. **10% per-operator cap (`voteCapBps`).** Bounds the maximum vote any single attacker can buy. The cap is sized from the other operators' bytes, so an operator's own bytes, self-dealt or not, never raise its own cap: at the cap its weight is exactly `voteCapBps` of (others + cap). The cap launches at 10% and is decrease-only within `[1%, 10%]`; lowering it toward 1% is the first tightening lever if attacks materialize.
2. **`age_ramp` floor.** A newly participating operator who wash-trades heavily still votes at a fraction of their bytes-weighted share for the first `age_ramp_months` months. Combined with the cap, this limits the speed-to-influence of a fresh attacker.
3. **Rolling-window decay.** Sustained wash trading is required across the full window to maintain the cap; a stopping attacker decays out over N epochs.

The attack is bounded but not eliminated. Future tightening options (deferred to a follow-up ADR if observed): raise `deliveryFloor`, gate vote weight on a verified-delivery threshold, introduce a non-linear wash-trade-detection penalty. The current parameters are calibrated for the testnet-and-early-mainnet regime where attacker cost-of-capital is high relative to expected governance return.

### Third-party credit

Credit to an operator raises `totalBytesInWindow`, and with it the quorum, the sensitive quorum, the proposal threshold and every other operator's share cap. Credit to operators that do not vote adds no votes, so a party that could credit any operator could block every vote. Let `W` be the vote weight that counts toward quorum: for and abstain on an ordinary proposal, for only on a sensitive one. Let `T` be the window total. An ordinary proposal needs `W ≥ 4% × T`, and a sensitive one needs `W ≥ 20% × T`. When each voter's weight equals its own window bytes, window bytes above `24 × W` on the other operators block an ordinary proposal, and bytes above `4 × W` block a sensitive one. Bytes that those operators already hold count toward these bounds. A share cap that cuts a voter's weight below its bytes lowers both bounds. The fee recipient gets each deposit back, so for it such credit would cost only gas.

`FeeRouter` therefore credits an operator from two sources only:

- **A known pool.** A sweep earns credit only if governance lists its `PaymentPool` deployment for its adapter and CCTP source domain ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)). A deployment's bytes come from the operator's own redemptions. The bridge adapter accepts a message from any sender, so a forged burn lands. It pays the fee recipient and earns no weight.
- **The operator itself.** A direct `deposit` credits only its caller. An operator that buys its own weight pays the wash-trading cost above, and its weight stays under its own share cap.

This closes credit by a third party. It does not close inflation by an operator itself. An operator's own bytes raise the quorum whether or not it votes. The capacity clamp bounds them, and each MiB costs `deliveryFloor`. A fee recipient that is also an operator gets its deposits back, so its own credit costs only gas and its capacity burn. The share cap bounds its weight. It does not bound the bytes that the operator adds to the quorum total. Only the operator's capacity clamp bounds those.

### Instant governance via join-then-serve-burst

Defended by `age_ramp`. A fresh operator whose run starts at `t=0` and that serves the entire network's traffic at `t=0+ε` votes at `(t / age_ramp_months × seconds_per_month)` of full weight for the first `age_ramp_months` months. With default `age_ramp_months = 6`, day-1 vote weight is ≈ 0.5% of full weight; week-1 is ≈ 3%. This forces sustained activity across both the bytes axis (rolling window) and the time axis (ramp). The ramp counts only continuous participation, and each epoch of it burns TOKEN, so aging addresses in advance costs the burn for every address and every epoch.

### Concentration

The per-operator cap (`voteCapBps`, launch 10%) is the primary concentration defense. Real delivery skews power-law in CDN markets, so bytes-weighting concentrates more readily than capacity-weighting. The cap launches at its 10% ceiling and is decrease-only within `[1%, 10%]`; governance can tighten it if observed concentration warrants but can never re-concentrate weight. Lowering the cap is preferable to lowering `windowEpochs`, because window-shortening would make governance more vulnerable to burst-traffic manipulation.

## Consequences

### Positive

- **Voting weight tracks demonstrated network contribution.** An operator who isn't serving has no vote; an operator who is serving heavily has weight proportional to that service (up to the cap).
- **Reuses the sweep data flow.** The bytes feed already rides each sweep. Marginal contract surface is two integer mappings, one trailing-sum helper, one tenure-ramp lookup.
- **Strengthens skin-in-the-game story.** Combined with [ADR 026 § Fee split](026-tokenomics.md#fee-split)'s per-byte operator payment, governance influence and economic upside both scale with actual delivery.

### Negative

- **Wash-trading is bounded but not zero-cost prevented.** The service fee on attacker-paid USDC is forfeit per cycle, and the attacker pays the burn. At cap floor (1%) and default parameters, attacker cost is non-trivial but not unaffordable. See [§ Threat Model — Wash-trading](#wash-trading-as-vote-buying).
- **Vote weight is more volatile than capacity-weighted weight.** A heavy traffic week ramps an operator's vote in days; a quiet quarter decays it out. Governance proposers cannot assume a fixed voting set; quorum computations must re-read the FeeRouter window state.
- **No on-chain aggregate vote-weight getter.** No contract exposes an aggregate vote weight; indexers and dashboards must compute totals from the FeeRouter-derived window (`totalBytesInWindow`) rather than a single contract read.
- **A governance-chain `FeeRouter` replacement resets vote weight.** `epochLength` is constructor-immutable per [ADR 016 § No proxy deployment patterns](016-contract-interactions.md#no-proxy-deployment-patterns), so a replacement `FeeRouter` starts with empty `bytesPerEpoch`. Vote weight is zero for all operators until sweeps refill the window. Pools name their `FeeRouter` as an immutable, so each pool deployment also names the replacement.
- **Indexer / off-chain reader impact.** Dashboards track the router's sweep-receipt event and keep a running `totalBytesPerEpoch` aggregate. Minor.

### Risks

- **Network in low-revenue phase has cheap attack economics.** At `R = $5K/week`, wash-trading the 10% cap costs only ~$650 / quarter in fees, plus the burn. Governance should be prepared to tighten `voteCapBps` toward 1% during the bootstrap-multisig phase if observed.
- **Operator with one large publisher could naturally exceed cap.** A legitimate edge-tier operator serving a single high-volume publisher hits the 10% cap easily. They are capped at 10% vote weight — same as a wash trader — which is the design intent (concentration defense applies uniformly). The cap should not be confused with a punishment for honest top carriers.
- **`age_ramp` and `windowEpochs` interaction window.** A new operator who serves heavily in their first month builds a saturated bytes window before their age-ramp completes. The multiplicative combination still gates them under both axes, but the per-axis behavior diverges from intuition. Document for governance proposers.

## Cross-ADR Impact

- **[ADR 009 — Governance Model](009-governance.md#adr-009-governance-model):** §Production: Operator-Weighted DAO Governance sources voting weight from this ADR's formula, with its clock anchored to governance-chain `FeeRouter` epoch accounting and its quorum calibration reading `FeeRouter.totalBytesInWindow`. Its Governable Parameters table carries `windowEpochs`, and its Consequences > Negative notes wash-trading-as-vote-buying.
- **[ADR 016 — Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model):** Contract Inventory `DecdnGovernor` row reads `FeeRouter` for vote weight. `classDiagram` `FeeRouter` exposes `totalBytesPerEpoch`, `bytesInWindow`, `totalBytesInWindow`; the `Governor` vote-weight edges target `FeeRouter`. `Contract: FeeRouter` section carries the sweep receiver, the `bytesPerEpoch` / `totalBytesPerEpoch` mappings, getters, `deliveryFloor` and `setWindowEpochs`. Cross-Contract Call Graph + Complete Call Table list `Governor → FeeRouter: bytesInWindow / totalBytesInWindow`. Deployment Order step 12 (`DecdnGovernor`) lists `FeeRouter` as a non-zero constructor input.
- **[ADR 026 — Tokenomics](026-tokenomics.md#adr-026-tokenomics):** §Governance states the served-bytes `vote_weight` formula and points its `Voting source` row at `FeeRouter` + this ADR. §Governable parameters with safety bounds carries `windowEpochs`.
- **[ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn):** Supplies participation per epoch (the credit gate), `declaredMbpsAtEpoch` (the clamp) and `participatingSince` (the tenure start).

## References

- [ADR 003 — Payment Model](003-payments.md#adr-003-payment-model)
- [ADR 009 — Governance Model](009-governance.md#adr-009-governance-model)
- [ADR 016 — Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model)
- [ADR 026 — Tokenomics](026-tokenomics.md#adr-026-tokenomics)
