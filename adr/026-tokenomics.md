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

**Distribution.** The genesis mint goes to fixed-schedule vesting contracts and to genesis-liquid recipients. The split between allocation groups is a business decision outside this ADR. No allocation group is a protocol mechanism: the protocol pays no TOKEN to publishers, clients or integrators, and no TOKEN amount depends on fees or traffic.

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
- Declared capacity is self-attested. It buys no traffic. It sets the operator's vote weight, and the burn is the price of that weight ([ADR 036 § Formula](036-capacity-voting-weight.md#formula)).

**Decentralization pressure.** The burn is linear in declared capacity. Every identity pays for at least its floor, so splitting one operator into many never costs less than one identity at the same capacity. The per-operator vote cap bounds the weight of a large operator ([ADR 036 § Concentration](036-capacity-voting-weight.md#concentration)).

**Supply impact.** At the example `k = 10⁻⁹` and a 1,000,000,000 supply, a 100 Mbps seat burns 100 TOKEN per epoch. 1,000 such seats burn about 0.5% of supply per year. Each epoch burns a share of the remaining supply, so supply decays and never runs out.

### What participation grants and does not grant

**Grants:**

- A place in the DHT: routing table, K-closest placement, `FIND_NODE` and STORE ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)).
- Vote weight equal to the capacity the operator pays the burn for, up to the share cap (see [§ Governance](#governance)).

**Does not grant:**

- Payment. The operator share of every redemption it serves (90% in the reference deployment, see [§ Fee split](#fee-split)) is paid with or without participation.
- Traffic. Requesters choose holders by their own RTT, price and reputation measurements.
- Yield. No gauge boost, no vote-escrow time decay, no delegator pool, no claim on USDC. None of that contract surface exists.

### Fee split

Each redemption splits in two steps. The split runs on two chains ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).

1. **Operator share, payment chain.** `PaymentPool.redeemMany` pays `operatorBps` of the paid amount to the operator in the same transaction. The reference deployment sets `operatorBps` to 9000 (90%). `operatorBps` is an immutable of each pool, so governance cannot lower it.
2. **Service fee, governance chain.** The rest of the redemption (10%) accrues in the pool. A permissionless `sweep` sends it over CCTP to `CctpSweepReceiver`. The receiver makes one `FeeRouter.deposit` for the sweep, which pays the whole amount to the fee recipient in the same call, and logs each operator's part with `SweepReceived`. `FeeRouter` holds no USDC.

**The payment path is immutable.** `PaymentPool.sweepRecipient → CctpSweepReceiver.feeRouter → FeeRouter`. Each pointer is an immutable ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).

**The fee recipient.** `FeeRouter.feeRecipient` receives every deposit. It is never zero and never the Timelock ([ADR 009 § Other protocol parameters](009-governance.md#other-protocol-parameters)). Governance changes it with `setFeeRecipient`, which is a sensitive proposal ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)). The fee recipient is paid as the network's service provider. It pays nothing to TOKEN holders.

**A sweep earns no weight.** A deposit adds nothing to any operator's vote weight, so the receiver needs no check of the burn's sender. `DecdnGovernor` reads the capacity history in `OperatorRegistry` as the voting-weight source ([ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)).

**No standing safety/insurance bucket.** There is no dedicated safety/insurance reserve and no `SafetyReserve` contract. User-facing incident recourse for downtime or bad-data delivery is not a protocol contract surface. See [§ Incident recourse](#incident-recourse-no-standing-reserve).

**Node-to-node cache-miss paid pulls follow the same path as every other redemption.** There is no bypass. A self-routed pull pays the service fee on every cycle.

**Gross client rate.** $0.01/GB: at parity with Bunny.net's budget tier and 4–20× cheaper than major traditional CDNs. No deCDN-specific premium.

**TOKEN demand.** Operators buy TOKEN to burn it, in amounts set by the seats and capacity they run. Demand grows with the number of participating operators and their declarations. It does not change with traffic. No contract routes revenue to TOKEN.

### Recognizing testnet operators

There is **no dedicated on-chain credit and no earmarked allocation** for testnet operators. The protocol has no on-chain operator grant. Any retroactive recognition of verified testnet contribution is a **discretionary off-chain distribution** from a genesis allocation: liquid TOKEN on a cliff/linear schedule that the allocation's holder sets, with **no protocol contract surface**. This keeps the contract set smaller and avoids on-chain grant/vest interactions. Off-chain USDC infrastructure subsidies carry early-operator unit economics ([§ Bootstrap mechanism — pre-seed USDC](#bootstrap-mechanism--pre-seed-usdc)).

**Howey framing.** A discretionary off-chain distribution for prior verifiable work (testnet) is distinct from ongoing service emission. The work that earned it is complete at TGE, and recipients receive liquid TOKEN, not a protocol-mediated yield. Its shape matches a founding-contributor grant.

### Governance

This is the design's strongest commitment. **Only operators vote.** Vote weight is the declared capacity an operator pays the burn for, capped per operator, with each unit of capacity ramped over the time the operator paid for it ([ADR 036 § Formula](036-capacity-voting-weight.md#formula)). A TOKEN holder that does not participate as an operator has zero voting weight. [ADR 009](009-governance.md#adr-009-governance-model) specifies the Governor, the bootstrap-multisig phase and sensitive proposals, and [ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics) lists every governance parameter.

**Why this is right:**

- When seed, team or holder classes vote on protocol parameters, the regulatory framing weakens: a "common enterprise" then votes on profit-like decisions.
- Operator-only governance mirrors how Filecoin's storage-provider class and Helium's hotspot class are the voting constituency in those networks.
- It enforces the consumed-input framing structurally rather than rhetorically.

**The operator guarantee** is the immutable `operatorBps` on each `PaymentPool`. Governance cannot lower it.

**Investor disposition.** Per the entity-structure design § Pattern A (Legal Fiction Separation), the structure excludes investors and other non-operator holders from DAO voting: DAO governance is permissionless and no-KYC, and investor influence goes to the Labs (C-Corp) equity layer (Series A+ board seats, standard preferred-stock protective provisions, indirect TOKEN exposure through Labs' TOKEN holdings). Term-sheet language does not promise a passive-governance path, because it is not an investor right.

**Bootstrap.** A bootstrap multisig schedules governance changes through the Timelock until it judges the operator set broad enough for operator voting ([ADR 009 § Bootstrap-multisig phase](009-governance.md#bootstrap-multisig-phase)).

### Operator economics

**The deposit is the only TOKEN-side requirement.** There is no optional lock for additional yield. The deposit must cover at least one epoch at the current rate to join ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)).

**Revenue.** `operatorBps` (90% in the reference deployment) of every redemption: direct USDC, in the same transaction, per byte, on the payment chain where the redemption lands. There is no TOKEN-denominated operator emission and no on-chain credit.

**Cost.** Each epoch, `d × k × totalSupply` TOKEN from the deposit, plus the operator's own hardware, bandwidth and power. The USDC cost of the burn per Mbps per epoch is `k × totalSupply × price`. Governance moves `k` to hold this cost near an off-chain target ([ADR 042 § k](042-participation-and-capacity-burn.md#k)).

**Example (100 Mbps seat, no starting TOKEN).**

- At `k = 10⁻⁹` and a 1,000,000,000 supply, the seat burns 100 TOKEN per epoch.
- The operator buys 2,600 TOKEN on the market and funds 26 epochs (about six months), the CLI default.
- The operator earns 90% of the bytes it serves in USDC, plus the off-chain pre-seed USDC subsidy in the first year.

### Incident recourse (no standing reserve)

There is no standing safety/insurance reserve and no `SafetyReserve` contract. Relay, sequencer and payment-pool downtime and bad-data delivery have **no protocol-funded recourse surface**. Reputation decay ([ADR 008](008-reputation.md#adr-008-reputation-system)) is the standing deterrent. No protocol contract holds funds for restitution, so any discretionary restitution is paid outside the protocol. This scope suits the testnet-scale launch; a future ADR may add a funded recourse surface before mainnet carries real customer SLAs.

### Bootstrap mechanism — pre-seed USDC

Bootstrap supply-side incentive is **$1M+ pre-seed USDC capital** (planning target: $3M), externally raised. USDC denomination insulates subsidy purchasing power from TOKEN price. The protocol commits to the funding mechanism (USDC, externally raised) and the size floor ($1M). The program structure and the use of funds are operational, not protocol decisions. [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow) is the canonical onboarding flow.

### Governable parameters with safety bounds

Every economic parameter is governable through the Timelock within bounds that the contracts enforce, whoever calls the setter. [ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics) lists each parameter, its launch value and its bounds. `operatorBps` is immutable per pool.

## Consequences

### Positive

- **Smaller contract surface.** The economic contract set is `OperatorRegistry` (node registry, deposit and burn), `FeeRouter` (governance-chain fee-recipient router), `DecdnGovernor`, `TimelockController`, `PaymentPool` and `TOKEN`. The content and origin contracts (`ContentBlacklist`, `OriginAssignment`, `PublisherRegistry`) and the bridge receiver `CctpSweepReceiver` sit outside it ([ADR 016 § Contract Inventory](016-contract-interactions.md#contract-inventory)). No protocol contract owns TOKEN or USDC: `OperatorRegistry` holds deposits for their operators, and `FeeRouter` pays the fee out in the call it arrives.
- **TOKEN is a consumed input.** Operators burn TOKEN to hold a seat and declared capacity. Passive holding earns nothing. There is no delegator pool, no lock yield and no per-holder claim on revenue.
- **Operator cash flow.** `operatorBps` (90% in the reference deployment) is liquid USDC per redemption.
- **USDC pre-seed removes TOKEN-price reflexivity in bootstrap.** Subsidy purchasing power does not fall with TOKEN's price.
- **Faking traffic buys nothing.** Operator revenue is per byte and paid by the client, so faking traffic does not raise revenue. Traffic gives no vote weight. Over-declaring capacity costs burn every epoch.

### Negative

- **Operators need TOKEN before they serve.** A new operator buys TOKEN on the market for its first deposit. The off-chain USDC subsidies offset this for early operators.
- **The seat's USDC price follows TOKEN's price.** Governance corrects it with `k` steps, within the step limit and the ~10-day proposal latency.
- **Governance bootstrap depends on multisig discipline.** The first 6–12 months run through a multisig; capacity-weighted DAO voting starts when the multisig executes the one-shot transition. Pre-transition parameter changes stay within [§ Governable parameters with safety bounds](#governable-parameters-with-safety-bounds).
- **Operator-only DAO is politically narrow.** Investors, team and other holders hold TOKEN but cannot vote unless they also operate. This is the deliberate regulatory-cleanliness commitment, consistent with entity design Pattern A.

### Risks

- **Seat price drift.** A fast move in TOKEN's price changes every operator's USDC cost at once. `k` falls by at most half per epoch, so a tenfold correction takes 4 epochs ([ADR 042 § k](042-participation-and-capacity-burn.md#k)).
- **Splitting above the floor.** Above the floor, several identities cost the same burn as one at the same total capacity. An operator that declares more than the vote cap allows can split past the cap. The cap and `age_ramp` still apply per identity.

## Cross-ADR Impact

- **[ADR 003: Payment Model](003-payments.md#adr-003-payment-model):** `PaymentPool` pays `operatorBps` in the redemption transaction and sweeps the service fee to the governance-chain `FeeRouter` (see [§ FeeRouter Integration](003-payments.md#feerouter-integration)).
- **[ADR 009: Governance Model](009-governance.md#adr-009-governance-model):** The voting-weight source is the declared capacity in `OperatorRegistry`, per [ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight). Non-operator holders carry zero weight. A change of fee recipient is a sensitive proposal.
- **[ADR 036: Capacity Voting Weight](036-capacity-voting-weight.md#adr-036-capacity-voting-weight):** Defines the voting-weight formula. Weight is `OperatorRegistry.declaredMbpsAtEpoch` for the last elapsed epoch, capped by a share of `totalDeclaredMbpsAtEpoch`. Each unit of it ramps over the time the operator paid for it in its current run, which begins at `participatingSince`.
- **[ADR 016: Smart Contract Interaction Model](016-contract-interactions.md#adr-016-smart-contract-interaction-model):** `OperatorRegistry` is the node registry and holds the deposits. `FeeRouter` pays the fee recipient.
- **[ADR 042: Participation and the Capacity Burn](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn):** Defines the deposit, the burn, participation and `k`.

## Deferred & Open

1. **Cross-chain TOKEN holders.** TOKEN may be bridged. A bridged holder must bring TOKEN back to the governance chain to fund a deposit. This is consistent with operator-only governance but worth being explicit about. It is most relevant for any holder cohort distributed without an operating expectation (for example, public-sale buyers).
