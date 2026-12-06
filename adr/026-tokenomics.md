# ADR 026: Tokenomics

**Status:** Draft

## Context

The economic model sits on top of paid byte delivery ([ADR 003](003-payments.md#adr-003-payment-model)). It must hold up against four objectives, all weighted equally:

1. **Simplicity / smaller contract surface.** Audit burden and operational complexity scale with the number of cooperating contracts, epoch-bucket accounting paths and pull-claim windows.
2. **An operational use for TOKEN.** TOKEN demand must come from the use of the network's capacity, not from a promise of yield.
3. **Operator decentralization.** The design must favor a diverse operator set over a few large operators.
4. **Regulatory defensibility.** The design must not resemble an investment contract under the Howey test, in particular the "solely from the efforts of others" prong.

This ADR is the economic-model umbrella. TOKEN is an input that operators consume. Each operator holds a TOKEN deposit in `OperatorRegistry`, and each epoch the registry burns a share of TOKEN supply from it, in proportion to the operator's declared capacity ([ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)). Holding TOKEN earns nothing and gives no vote. Governance is operator-only.

### Inputs assumed by this ADR

Pre-mainnet design with no holder-compensation or contract-migration concerns. About $1M+ pre-seed USDC capital is secured (planning target $3M); program structure is operational and tracked separately. 2026 unmetered-bandwidth provider economics (1 Gbps VPS, 10 Gbps dedicated, 100 Gbps edge tiers) apply; dedicated-bandwidth nodes are realistic at every scale band the protocol is sized for.

## Decision

The protocol's economic model is defined by the following sections.

### Supply and distribution

**Supply.** 1,000,000,000 TOKEN at genesis. TOKEN is an `ERC20` with `ERC20Burnable` and `ERC20Permit`. The genesis mint is the only mint. Operators burn TOKEN from their deposits each epoch, so `totalSupply` only falls ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)).

#### Vesting releases liquid TOKEN

Vesting contracts release TOKEN unlocked into the recipient's wallet. Funding a deposit in `OperatorRegistry` is opt-in and needs a running node. A recipient that does not operate holds liquid TOKEN. It has no yield path and no governance weight (see [§ Governance](#governance)). Passive holding earns nothing.

#### No protocol-issued node-bootstrap fund

External pre-seed USDC capital ($1M+) funds the bootstrap supply-side incentive. Subsidy purchasing power therefore does not depend on TOKEN's price. Program structure is operational and tracked separately. See [§ Bootstrap mechanism — pre-seed USDC](#bootstrap-mechanism--pre-seed-usdc).

### The capacity burn

The deposit and its burn are TOKEN's one protocol use. [ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn) defines them. In summary:

- Each epoch, a participating operator pays `d × k × totalSupply` TOKEN, where `d = max(declaredMbps, floor)` ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)).
- The registry burns what it charges. The operator holds nothing from a used epoch that it can sell or redeem.
- The deposit pays the burn and nothing else. It earns nothing. The operator can withdraw what has not been burned.
- The charge is per declared Mbps, busy or idle. Traffic, revenue and other operators do not change it.
- Governance moves only `k`, in steps of 50% to 120% per epoch, and the floor `minDeclaredMbps`, within [100, 1000] Mbps ([ADR 042 § k](042-participation-and-capacity-burn.md#k), [ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)).
- Declared capacity is self-attested. It buys no traffic. It sets the per-epoch clamp on the operator's vote credit ([ADR 036 § Formula](036-served-bytes-voting-weight.md#formula)).

**Decentralization pressure.** The burn is linear in declared capacity. Every identity pays for at least its floor, so splitting one operator into many never costs less than one identity at the same capacity. The per-operator vote cap bounds the weight of a large operator ([ADR 036 § Concentration](036-served-bytes-voting-weight.md#concentration)).

**Supply impact.** At the example `k = 10⁻⁹` and a 1,000,000,000 supply, a 100 Mbps seat burns 100 TOKEN per epoch. 1,000 such seats burn about 0.5% of supply per year. Each epoch burns a share of the remaining supply, so supply decays and never runs out.

### What participation grants and does not grant

**Grants:**

- A place in the DHT: routing table, K-closest placement, `FIND_NODE` and STORE ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)).
- Vote credit for the bytes the operator serves, up to its declared capacity (see [§ Governance](#governance)).

**Does not grant:**

- Payment. The operator share of every redemption it serves (90% in the reference deployment, see [§ Fee split](#fee-split)) is paid with or without participation.
- Traffic. Requesters choose holders by their own RTT, price and reputation measurements.
- Yield. No gauge boost, no vote-escrow time decay, no delegator pool, no claim on USDC. None of that contract surface exists.

### Fee split

Each redemption splits in two steps. The split runs on two chains ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).

1. **Operator share, payment chain.** `PaymentPool.redeemMany` pays `operatorBps` of the paid amount to the operator in the same transaction. The reference deployment sets `operatorBps` to 9000 (90%). `operatorBps` is an immutable of each pool, so governance cannot lower it.
2. **Service fee, governance chain.** The rest of the redemption (10%) accrues in the pool. A permissionless `sweep` sends it over CCTP to `CctpSweepReceiver`, together with the operator's served bytes. The receiver calls `FeeRouter.depositSweep`, which pays the whole amount to the fee recipient in the same call. `FeeRouter` holds no USDC.

**The payment path is immutable.** `PaymentPool.sweepRecipient → CctpSweepReceiver.feeRouter → FeeRouter → OperatorRegistry`. Each pointer is an immutable, and the deploy checks the governance-chain part ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).

**The fee recipient.** `FeeRouter.feeRecipient` receives every deposit. It is never zero and never the Timelock ([ADR 009 § Other protocol parameters](009-governance.md#other-protocol-parameters)). The deploy takes it as `FEE_RECIPIENT`. Governance changes it with `setFeeRecipient`, which is a sensitive proposal ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)). The fee recipient is paid as the network's service provider. It pays nothing to TOKEN holders.

**Weight credit.** Each deposit also credits served bytes to the operator for the arrival epoch. The credit is `min(servedBytes, amount × 1 MiB / deliveryFloor)`. The operator's paid capacity for the epoch then clamps it to `declaredMbpsAtEpoch × epochLength × 125 000` bytes. An operator that does not participate in the arrival epoch gets no credit. The USDC still goes to the fee recipient.

The per-epoch served-bytes counters do not drive payouts. `DecdnGovernor` reads them as the voting-weight source ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight)).

**No standing safety/insurance bucket.** There is no dedicated safety/insurance reserve and no `SafetyReserve` contract. User-facing incident recourse for downtime or bad-data delivery is not a protocol contract surface. See [§ Incident recourse](#incident-recourse-no-standing-reserve).

**Node-to-node cache-miss paid pulls follow the same path as every other redemption.** There is no bypass. A self-routed pull pays the service fee on every cycle. The fee is the wash-trading deterrent ([ADR 036 § Wash-trading as vote-buying](036-served-bytes-voting-weight.md#wash-trading-as-vote-buying)).

**Gross client rate.** $0.01/GB: at parity with Bunny.net's budget tier and 4–20× cheaper than major traditional CDNs. No deCDN-specific premium.

**TOKEN demand.** Operators buy TOKEN to burn it, in amounts set by the seats and capacity they run. Demand grows with the number of participating operators and their declarations. It does not change with traffic. No contract routes revenue to TOKEN.

### Recognizing testnet operators

There is **no dedicated on-chain credit and no earmarked allocation** for testnet operators. The protocol has no on-chain operator grant. Any retroactive recognition of verified testnet contribution is a **discretionary off-chain Treasury TGE-unlock distribution**: liquid TOKEN on a cliff/linear schedule that the Treasury allocation's holder sets, with **no protocol contract surface**. This keeps the contract set smaller and avoids on-chain grant/vest interactions. Off-chain USDC infrastructure subsidies carry early-operator unit economics ([§ Bootstrap mechanism — pre-seed USDC](#bootstrap-mechanism--pre-seed-usdc)).

**Howey framing.** A discretionary off-chain distribution for prior verifiable work (testnet) is distinct from ongoing service emission. The work that earned it is complete at TGE, and recipients receive liquid TOKEN, not a protocol-mediated yield. Its shape matches a founding-contributor grant.

### App Incentives

App Incentives (19% / 190M TOKEN) funds demand-side adoption: publishers serving content via deCDN and apps that integrate deCDN as their CDN backend. It is a customer-acquisition incentive aimed at consumers of the service, not at TOKEN holders. Publisher Rebates are the volume-scaling demand lever.

**Distribution mechanism.** 20% unlocked at TGE, then 48-month linear (monthly) into a dedicated Timelock-controlled multisig (separate wallet from operational Treasury for accounting cleanliness). No on-chain contract; both sub-programs are Treasury-multisig-administered.

**Sub-programs (governance norm, not on-chain enforced).** The 15/4 split below is a DAO-rebalanceable norm within the 19% envelope.

1. **Publisher Rebates (~15pp / 150M TOKEN indicative).** Quarterly TOKEN rebate to enrolled publishers whose USDC fee contributions exceed a minimum threshold. Mechanism:
   - Publishers enroll by signing a rebate-program agreement from their vetted publisher wallet.
   - Each quarter, Treasury multisig audits served-bytes attributed to each enrolled publisher using `FeeRouter` accounting data.
   - Rebate paid in TOKEN, denominated as a DAO-tunable fraction of the publisher's quarterly USDC FeeRouter contribution.
   - Indicative quarterly budget: (190M × 15/19) / 16 quarters ≈ 9.375M / quarter; unused budget rolls forward.

2. **Integration Grants (~4pp / 40M TOKEN indicative).** Milestone-based lump-sum grants to projects integrating deCDN as their CDN backend. Targets: CMS plugins, framework adapters, hosting platforms, language SDKs beyond Rust. Per-project ceiling is DAO-tunable; indicative range 50K–500K TOKEN.

**Howey framing.** Publisher Rebates are TOKEN-denominated discounts to paying customers — analogous to airline frequent-flyer miles or AWS cloud credits, not investment contracts. Integration Grants are milestone-based work-for-hire payouts. Neither is conditional on the recipient holding TOKEN; neither generates an expectation of profit from "the efforts of others."

**Constraints.** Co-marketing spend (case studies, conferences, advertising) is funded from a separate marketing budget, not from App Incentives.

### Governance

This is the design's strongest commitment.

**Voting weight.**

```
vote_weight(op, t) = min(
    capped_served_window(op, t),
    voteCapBps × others_bytes_window(op, t) / (10_000 − voteCapBps)
) × age_ramp(op, t)

capped_served_window(op, t) = Σ_{e = endEpoch(t)-N+1 .. endEpoch(t)} min(
    FeeRouter.bytesPerEpoch[op][e],
    OperatorRegistry.declaredMbpsAtEpoch(op, e) × epochLength × 125_000
)
age_ramp(op, t)            = min((t − OperatorRegistry.participatingSince(op) × epochLength) / (age_ramp_months × seconds_per_month), 1.0)
endEpoch(t)                = (t / EPOCH_LENGTH) == 0 ? ∅ : (t / EPOCH_LENGTH) − 1   // last fully-elapsed epoch; ∅ ⇒ weight 0
N                          = windowEpochs                                               // default 13 (~1 quarter)
```

[ADR 036 § Formula](036-served-bytes-voting-weight.md#formula) gives the full derivation.

- A newly participating operator votes at zero. Full weight needs `age_ramp_months` of continuous participation and sustained delivery across the `windowEpochs` trailing window.
- The design defends against "buy your way to instant governance" on both axes. `age_ramp` gates speed-to-influence by tenure, and the rolling bytes window requires sustained activity.
- Vote weight scales with served, USDC-backed bytes, capped per epoch by declared capacity. TOKEN held counts for nothing.
- **Per-operator voting cap = 10% of total bytes-weighted weight.** The cap launches at the 10% ceiling and is decrease-only within `[1%, 10%]`. It is the primary defense against bytes-weighted concentration in a power-law-skewed CDN traffic distribution. Launching at the ceiling keeps quorum reachable while the operator set is thin, and every later move only decentralizes.

**Non-operator TOKEN holders have zero voting weight.** A TOKEN holder votes only when it also participates as an operator and serves bytes. A participating operator that delivers no bytes still has zero vote weight.

**Why this is right:**

- When seed, team or holder classes vote on protocol parameters, the regulatory framing weakens: a "common enterprise" then votes on profit-like decisions.
- Operator-only governance mirrors how Filecoin's storage-provider class and Helium's hotspot class are the voting constituency in those networks.
- It enforces the consumed-input framing structurally rather than rhetorically.

**Operator guarantee.** The operator guarantee is the immutable `operatorBps` on each `PaymentPool`. Governance cannot lower it.

**Investor disposition is consistent with the existing entity design.** Per the entity-structure design § Pattern A (Legal Fiction Separation), the existing structure already excludes investors and other non-operator holders from DAO voting by structure: DAO governance is permissionless and no-KYC, and investor influence is routed to the Labs (C-Corp) equity layer (Series A+ board seats, standard preferred-stock protective provisions, indirect TOKEN exposure via Labs' TOKEN holdings). DAO voting is restricted to operators. Term-sheet language should not promise a passive-governance path, because that was never a designed-in investor right.

**Governance parameters.**

| Parameter | Value | Source |
|---|---|---|
| Voting source | Governance-chain `FeeRouter.bytesInWindow` (fed by sweeps) capped per epoch by `OperatorRegistry.declaredMbpsAtEpoch`, + `FeeRouter.totalBytesInWindow` × `age_ramp(OperatorRegistry.participatingSince)` | [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) |
| Proposal threshold | 0.1% of total bytes-weighted weight | matches [ADR 009](009-governance.md#adr-009-governance-model) |
| Quorum | 4% of total bytes-weighted weight | matches [ADR 009](009-governance.md#adr-009-governance-model) |
| Sensitive proposals | `for ≥ 2/3 × (for + against + abstain)`, quorum 20% in votes for, 7-day Timelock delay | [ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals) |
| Voting delay | 1 day | matches [ADR 009](009-governance.md#adr-009-governance-model) |
| Voting period | 7 days | matches [ADR 009](009-governance.md#adr-009-governance-model) |
| Timelock | 48 hours | matches [ADR 009](009-governance.md#adr-009-governance-model) |
| Total governance latency | ≈10 days | matches [ADR 009](009-governance.md#adr-009-governance-model) |
| Delegation | EIP-712 (Governor Bravo pattern): voting power is delegable; the deposit is not | this ADR |
| Per-operator voting cap | 10% of total bytes-weighted weight (launch value; decrease-only) | this ADR ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) for full formula) |
| `windowEpochs` (served-bytes trailing window) | 13 (~1 quarter) | [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) |

**Bootstrap governance: temporary multisig phase.**

The voting set is narrow at launch (likely <50 operators in the first 6–12 months). Served-bytes-weighted governance before the operator set is broad risks a hostile takeover through a cheap operator fleet.

- For the first 6–12 months, a bootstrap multisig schedules governance proposals instead of operator vote, still subject to the standard Timelock delay (see [ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase)). It is separate from the emergency multisig and holds no pause power.
- The transition to operator-weighted governance is a single Timelock batch that the multisig schedules when it judges the operator set broad enough. The batch moves the Timelock's `PROPOSER_ROLE` and `CANCELLER_ROLE` from the multisig to `DecdnGovernor` and grants `CANCELLER_ROLE` to the canceller multisig. After it, the bootstrap multisig can no longer schedule anything, including its own reinstatement (see [ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase)).
- Before the transition, the multisig can execute parameter changes within the safety bounds in [§ Governable parameters with safety bounds](#governable-parameters-with-safety-bounds).

### Operator economics

**The deposit is the only TOKEN-side requirement.** There is no optional lock for additional yield. The deposit must cover at least one epoch at the current rate to join ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)).

**Revenue.** `operatorBps` (90% in the reference deployment) of every redemption: direct USDC, in the same transaction, per byte, on the payment chain where the redemption lands. There is no TOKEN-denominated operator emission and no on-chain credit.

**Cost.** Each epoch, `d × k × totalSupply` TOKEN from the deposit, plus the operator's own hardware, bandwidth and power. The USDC cost of the burn per Mbps per epoch is `k × totalSupply × price`. Governance moves `k` to hold this cost near an off-chain target ([ADR 042 § k](042-participation-and-capacity-burn.md#k)).

**Example (100 Mbps seat, no starting TOKEN).**

- At `k = 10⁻⁹` and a 1,000,000,000 supply, the seat burns 100 TOKEN per epoch.
- The operator buys 2,600 TOKEN on the market and funds 26 epochs (about six months), the CLI default.
- The operator earns 90% of the bytes it serves in USDC, plus the off-chain pre-seed USDC subsidy in the first year.
- At a 100 Mbps floor seat, the vote clamp is about 7.6 TB per epoch. A voting operator declares more only when it serves more than that.

### Incident recourse (no standing reserve)

There is no standing safety/insurance reserve and no `SafetyReserve` contract. Relay, sequencer and payment-pool downtime and bad-data delivery have **no protocol-funded recourse surface**. Reputation decay ([ADR 008](008-reputation.md#adr-008-reputation-system)) is the standing deterrent. No protocol contract holds funds for restitution, so any discretionary restitution is paid outside the protocol. This scope suits the testnet-scale launch; a future ADR may add a funded recourse surface before mainnet carries real customer SLAs.

### Bootstrap mechanism — pre-seed USDC

Bootstrap supply-side incentive is **$1M+ pre-seed USDC capital** (planning target: $3M), externally raised. USDC denomination insulates subsidy purchasing power from TOKEN price. The protocol commits to the funding mechanism (USDC, externally raised) and the size floor ($1M). The operational program structure is tracked separately as an operational concern, not as a protocol decision.

Approximate use of pre-seed USDC:

| Use | Approx allocation | Notes |
|---|---:|---|
| Operator infrastructure subsidies (direct USDC) | ~85% | Covers VPS/bandwidth for the first 12 months for early operators; the primary lever that makes first-year operator unit economics positive (there is no on-chain TOKEN credit) |
| Incident-contingency buffer (USDC) | ~10% | Discretionary buffer for incident restitution before fee inflows reach steady state; held outside any protocol contract |
| Audits, legal, contingency | ~5% | Operational, not protocol-bound |

[ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) is the canonical onboarding flow.

### Governable parameters with safety bounds

Every economic parameter is governable through the Timelock ([ADR 009](009-governance.md#adr-009-governance-model)) within bounds that the contracts enforce. [ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters) lists the burn parameters.

| Parameter | Launch value | Bounds |
|---|---:|---|
| `k` (burn share per Mbps per epoch, on `OperatorRegistry`) | `LAUNCH_K` | Above 0; per epoch 50% to 120% of `k` at the epoch start; no fixed range |
| `minDeclaredMbps` (on `OperatorRegistry`) | 100 Mbps | [100, 1000] Mbps |
| `age_ramp_months` | 6 | [1, 24] |
| Per-operator voting cap | 10% | [1%, 10%], decrease-only |
| `windowEpochs` (served-bytes voting window, on `FeeRouter`) | 13 | [4, 26] |
| `deliveryFloor` (USDC micro-units per MiB of weight, on `FeeRouter`) | 1 | [1, 1000] |
| `feeRecipient` (on `FeeRouter`) | `FEE_RECIPIENT` | Never zero; sensitive proposal |
| `operatorBps` (on each `PaymentPool`) | 9000 | Immutable per pool |

#### Setter contract-level bound enforcement

Parameter setters on `FeeRouter`, `OperatorRegistry` and `DecdnGovernor` are role-gated and bound-checked at the contract level. Bounds hold regardless of caller. Out-of-range writes revert.

## Consequences

### Positive

- **Smaller contract surface.** The economic contract set is `OperatorRegistry` (node registry, deposit and burn), `FeeRouter` (governance-chain sweep receiver and served-bytes accountant), `DecdnGovernor`, `TimelockController`, `PaymentPool` and `TOKEN`. The content and origin contracts (`ContentBlacklist`, `OriginAssignment`, `PublisherRegistry`) and the bridge receiver `CctpSweepReceiver` sit outside it ([ADR 016 § Contract Inventory](016-contract-interactions.md#contract-inventory)). No protocol contract owns TOKEN or USDC: `OperatorRegistry` holds deposits for their operators, and `FeeRouter` pays the fee out in the call it arrives.
- **TOKEN is a consumed input.** Operators burn TOKEN to hold a seat and declared capacity. Passive holding earns nothing. There is no delegator pool, no lock yield and no per-holder claim on revenue.
- **Operator cash flow.** `operatorBps` (90% in the reference deployment) is liquid USDC per redemption.
- **USDC pre-seed removes TOKEN-price reflexivity in bootstrap.** Subsidy purchasing power does not fall with TOKEN's price.
- **Wash trading buys little.** Operator revenue is per byte and paid by the client, so faking traffic does not raise revenue. Each credited byte costs the service fee, and declared capacity caps the credit. Over-declaring capacity costs burn and grants no weight for bytes not delivered.

### Negative

- **Operators need TOKEN before they serve.** A new operator buys TOKEN on the market for its first deposit. The off-chain USDC subsidies offset this for early operators.
- **The seat's USDC price follows TOKEN's price.** Governance corrects it with `k` steps, within the step limit and the ~10-day proposal latency.
- **Governance bootstrap depends on multisig discipline.** The first 6–12 months run through a multisig; served-bytes-weighted DAO voting starts when the multisig executes the one-shot transition. Pre-transition parameter changes stay within [§ Governable parameters with safety bounds](#governable-parameters-with-safety-bounds).
- **Operator-only DAO is politically narrow.** Investors, team and other holders hold TOKEN but cannot vote unless they also operate. This is the deliberate regulatory-cleanliness commitment, consistent with entity design Pattern A.

### Risks

- **Seat price drift.** A fast move in TOKEN's price changes every operator's USDC cost at once. `k` falls by at most half per epoch, so a tenfold correction takes 4 epochs ([ADR 042 § k](042-participation-and-capacity-burn.md#k)).
- **Splitting above the floor.** Above the floor, several identities cost the same burn as one at the same total capacity. An operator that serves more than the vote cap can split past the cap. The cap and `age_ramp` still apply per identity.

## Cross-ADR Impact

- **[ADR 003: Payment Model](003-payments.md#adr-003-payment-model):** `PaymentPool` pays `operatorBps` in the redemption transaction and sweeps the service fee to the governance-chain `FeeRouter` (see [§ FeeRouter Integration](003-payments.md#feerouter-integration)).
- **[ADR 009: Governance Model](009-governance.md#adr-009-governance-model):** The voting-weight source is served-bytes weight from the governance-chain `FeeRouter` bytes ledger, fed by sweeps, per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). Non-operator holders carry zero weight. A change of fee recipient is a sensitive proposal.
- **[ADR 036: Served-Bytes Voting Weight](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight):** Defines the voting-weight formula. Each epoch's bytes are capped at what `OperatorRegistry.declaredMbpsAtEpoch` could deliver over that epoch, and tenure ramps from `participatingSince`.
- **[ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model):** `OperatorRegistry` is the node registry and holds the deposits. `FeeRouter` is the governance-chain sweep receiver and pays the fee recipient.
- **[ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn):** Defines the deposit, the burn, participation and `k`.

## Deferred & Open

1. **App Incentives 15/4 split governance.** The publisher-rebate / integration-grant split (150M / 40M indicative) is a governance norm, not on-chain enforced. Confirm DAO can rebalance within the 19% envelope without requiring an ADR amendment.
2. **Cross-chain TOKEN holders.** TOKEN may be bridged. A bridged holder must bring TOKEN back to the governance chain to fund a deposit. This is consistent with operator-only governance but worth being explicit about. It is most relevant for any holder cohort distributed without an operating expectation (for example, public-sale buyers).
