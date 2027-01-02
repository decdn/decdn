# ADR 009: Governance Model

**Status:** Draft

## Context

[ADR 026](026-tokenomics.md#adr-026-tokenomics) defines the tokenomics model. The governance-relevant primitives are:

1. `OperatorRegistry` holds each operator's TOKEN deposit, burns `d × k × totalSupply` from it each epoch, and exposes `participatingSince(operator)` as the start of the run that the `age_ramp` counts ([ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)).
2. The governance-chain `FeeRouter` receives sweeps from payment-chain pools and forwards each swept service fee to the fee recipient. It holds no weight state. Voting weight comes from `OperatorRegistry` capacity data ([ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)).

Governance is a separate concern: how protocol parameters change, who can change them, and which safety mechanisms exist. The governance contracts (`DecdnGovernor`, `TimelockController`) ship in the day-one single-audit-pass surface ([ADR 016 § Contract Inventory](016-contract-interactions.md#contract-inventory)). What differs by phase is the governance process, not the contract surface. At launch, a bootstrap multisig schedules changes while the operator set is too thin for operator-weighted DAO voting to be safe. When the bootstrap multisig judges the operator set broad enough, it executes a one-shot transition to operator-weighted DAO governance.

This ADR covers:

1. The bootstrap-multisig phase
2. The production governance model (OpenZeppelin Governor with capacity weight)
3. Sensitive proposals and the canceller multisig
4. The rationale for the safety bounds on governable parameters
5. The foundation and the emergency multisig

## Decision

### Bootstrap-multisig phase

Post-launch, the voting set is narrow (likely <50 participating operators in the first 6–12 months). Capacity-weighted DAO voting at that size risks a hostile takeover through a cheap operator fleet. The bootstrap multisig operates the protocol in this phase, within the safety bounds in [ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics).

**Composition.** 5-of-9 multisig (separate from the [emergency multisig](#emergency-multisig)) with geographically and organizationally diverse signers. Signer set publicly disclosed.

**Capabilities.** All parameter updates within the safety bounds, scheduled through the Timelock with its 48-hour delay.

**Mechanism.** The multisig never holds `GOVERNANCE_ROLE`. The `TimelockController` holds it from deployment onward, so the Timelock delay applies to every parameter change, whoever requested it. The bootstrap phase confines the right to schedule: the bootstrap multisig holds the Timelock's `PROPOSER_ROLE` and `CANCELLER_ROLE`, and `DecdnGovernor` holds neither. `DecdnGovernor.propose` reverts until the Governor holds `PROPOSER_ROLE`, so no proposal from the thin early electorate waits to execute after the transition. The Governor's vote-weight sources are wired at deployment. On Ethereum mainnet the deploy requires a bootstrap multisig, because the Governor would otherwise propose at genesis while its proposal threshold and quorum are zero. A testnet deploy may skip the phase.

**Transition.** The phase ends when the bootstrap multisig schedules one Timelock batch. It is a manual decision. The multisig takes it when it judges the operator set broad and diverse enough, and it publishes the evidence it weighs, for example how many independent operators have participated for several months and how much traffic they carry. One condition applies: for the last `age_ramp_months`, the share cap did not bind on the main independent operators. The multisig computes that cap from the capacity of the independent operators only, because anyone can add capacity to raise a cap. While the cap binds, cheap new capacity can block sensitive proposals, and new addresses can outvote old operators early ([ADR 036 § Threat Model](036-capacity-voting-weight.md#threat-model)). The condition permits the transition and does not trigger it. No threshold on operator count or declared capacity triggers it, because anyone can declare capacity to cross such a threshold and leave after the handover. The batch targets the `TimelockController` itself, which administers its own roles. It has five legs, in this order:

1. Grant `PROPOSER_ROLE` to `DecdnGovernor`.
2. Grant `CANCELLER_ROLE` to `DecdnGovernor`.
3. Revoke `PROPOSER_ROLE` from the bootstrap multisig.
4. Revoke `CANCELLER_ROLE` from the bootstrap multisig.
5. Grant `CANCELLER_ROLE` to the canceller multisig ([§ Canceller](#canceller)), which must hold code.

The canceller grant comes last, so it holds also when the canceller multisig is the bootstrap multisig. `executeBatch` runs all five legs in one transaction. No standing party can reverse the transition: the bootstrap multisig loses `PROPOSER_ROLE`, so it can no longer schedule anything, including its own reinstatement. Only the DAO could re-grant the role, through a sensitive proposal.

**Duration.** About 6–12 months expected, not a fixed calendar.

### Production: Operator-Weighted DAO Governance

Governance runs on OpenZeppelin `Governor` on the governance chain (Ethereum L1, [ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)). Voting weight is the declared capacity an operator pays the burn for, capped per operator, with each unit of capacity ramped over the time the operator paid for it ([ADR 036 § Formula](036-capacity-voting-weight.md#formula)). The voting delay, period, threshold, quorum, Timelock delay and per-operator cap are listed in [ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics). Voting power is delegable by EIP-712 signature (Governor Bravo pattern); the deposit is not.

The clock is timestamp-based to align with the epoch-keyed capacity history in `OperatorRegistry`. The Governor computes weight from `OperatorRegistry` directly, not through an `IVotes` surface.

**Timelock plumbing.** `DecdnGovernor` takes the Timelock in its constructor as an immutable and schedules every proposal as one Timelock batch. A queued proposal follows its Timelock operation: pending reads `Queued`, done reads `Executed`, and a cancellation in the Timelock reads `Canceled`. The Governor has no timelock setter, and `relay` is disabled, so a proposal acts only through the Timelock.

**Proposer suffix.** A proposal's description ends with `#proposer=<proposer address>`. The address is the last 42 characters: `0x` in lower case, then 40 hex digits. `DecdnGovernor.propose` reverts with `ProposerSuffixMissing` when the description has no such suffix. It reverts with `GovernorRestrictedProposer` when the address is not the caller. A contract wallet names its own address, not a signer's. Without the suffix, another operator can propose the same calls and description first. That operator then becomes the proposer of that id and can cancel it while it is pending. A canceled id cannot be proposed again. The suffix puts the proposer in the description. The proposal id is a hash of the calls and the description. Thus only that proposer can create that id.

**Quorum and threshold are calibrated against the network capacity total**, `OperatorRegistry.totalDeclaredMbpsAtEpoch`, not against TOKEN supply or the capped-and-ramped weighted total. The unramped total is a tractable upper bound for the weighted sum, which would cost a read of every operator's capacity history, so quorum and threshold are conservative, most of all after fast growth. A lapsed operator that nobody has poked stays in the total, which raises the quorum and the share cap of every other operator ([ADR 036 § The network capacity total](036-capacity-voting-weight.md#the-network-capacity-total)).

**Timing.** The 7-day voting period balances responsiveness with participation. With the 1-day delay and the 48-hour Timelock, the total governance delay is about 10 days, longer than the OpenZeppelin defaults, to fit operator-class participation cadence. A sensitive proposal takes at least about 15 days.

**Non-operator TOKEN holders carry zero voting weight.** Traders, passive holders, vesting recipients and any holder that does not participate as an operator have no vote. Passive holding earns neither revenue nor governance privilege ([ADR 026 § Governance](026-tokenomics.md#governance)).

#### Non-operator holder protection

The operator guarantee is contract-level. Each `PaymentPool` fixes `operatorBps` as an immutable, so governance cannot lower the operator's share of a redemption ([ADR 026 § Fee split](026-tokenomics.md#fee-split)). The payment path from each pool to `FeeRouter` is immutable. Governance chooses only who receives the service fee from then on, through a sensitive proposal. No vote reaches money already paid.

#### Investor disposition

Investors vote only as operators. The disposition is canonical in [ADR 026 § Governance](026-tokenomics.md#governance).

### Sensitive proposals

A proposal is sensitive when it changes who is paid the service fee or who may act on the protocol. `DecdnGovernor.propose` classifies each proposal from its calls and emits `SensitiveProposal(proposalId)` for a sensitive one. `isSensitive(proposalId)` returns the class. A proposal is sensitive when any of its calls:

- targets the `TimelockController`;
- targets `DecdnGovernor`;
- calls `setFeeRecipient(address)` on any target;
- calls `grantRole`, `revokeRole` or `renounceRole` on any target, for every role.

A regional-body call on `ContentBlacklist` is a `FOUNDATION_ROLE` call, not in this list. A cut to the vote cap is sensitive, because it targets the Governor. A lower cap lowers every capped vote, but the quorum stays a share of the network capacity. At the 1% floor, ten equal operators that all vote for cast about 9% of that capacity, short of the 20% sensitive quorum. A cut can therefore stop all sensitive proposals, and the cap never rises again, so only voters who can pass a sensitive proposal can make the cut. All other parameter changes, `scaleK` and `setMinDeclaredMbps` included, are ordinary.

A sensitive proposal passes only when:

- **Majority.** `for ≥ 2/3 × (for + against + abstain)`, and `for > 0`.
- **Quorum.** Votes for reach 20% of the network capacity total at the snapshot, five times the ordinary 4% base.
- **Delay.** The Governor schedules it with a Timelock delay of `max(minDelay, 7 days)`.

The Timelock and the Governor are the levers that could bypass every other rule, so a change to either is sensitive. Until a fee-recipient change executes, every `FeeRouter.forward` pays the current recipient. After it executes, the balance that is not forwarded goes to the new recipient.

### Canceller

After the transition, the canceller multisig holds the Timelock's `CANCELLER_ROLE` beside `DecdnGovernor` ([§ Bootstrap-multisig phase](#bootstrap-multisig-phase)). Before the transition, the bootstrap multisig holds it.

- **Power.** It cancels a queued Timelock operation while the operation waits for its delay.
- **Limits.** It cannot propose, schedule or execute anything. It holds no `GOVERNANCE_ROLE`, no pause power and no funds.
- **Rotation.** The role is the Timelock's own. Changing its holder is a call to the Timelock, so it is a sensitive proposal.

On-chain, the role can cancel any queued operation. The legal entity that holds the canceller multisig binds, in its articles, the grounds on which it may cancel:

- a proposal that would break applicable law or the articles;
- a sensitive proposal that was not announced: published with its full calls at least 30 days before its vote opens and, for a change of the foundation or the fee recipient, with the documents in [§ Replacing the foundation](#replacing-the-foundation);
- an operation whose execution reverts, for example a `k` step that exceeds its epoch's step limit or whose epoch has passed ([ADR 042 § k](042-participation-and-capacity-burn.md#k)).

It may not cancel an announced sensitive proposal, an ordinary parameter proposal, or a proposal that replaces its own multisig on any other ground. The source of a voter's weight is not a ground: weight is bought with burned TOKEN by design ([ADR 036 § Buying weight](036-capacity-voting-weight.md#buying-weight)). Every cancellation is visible on-chain. The notice rule protects the fee-recipient choice: the payment pointers are immutable, so an announced change gives operators 30 days to see it and vote.

### Governance permanence

The bootstrap → operator-DAO handoff is irreversible ([§ Bootstrap-multisig phase](#bootstrap-multisig-phase)). Once `PROPOSER_ROLE` moves to `DecdnGovernor`, only an operator vote schedules a change. No party can propose, reverse or pre-empt an operator vote. The canceller multisig can only stop a queued operation on the grounds in [§ Canceller](#canceller).

The *Howey* "efforts of others" prong and the "sufficient decentralization" argument for secondary trading depend on no party holding ongoing managerial control over the protocol ([ADR 026 § Governance](026-tokenomics.md#governance), and the entity design in `internal/Legal/entity-structure-design.md` § Pattern A). The canceller cannot direct the protocol. It can only hold back a change that breaks the law or the articles, skips the notice period or would revert.

What a vote decides is bounded. Governance sets the protocol's parameters inside the safety bounds and chooses the fee recipient from then on. Governance holds no funds. The fee recipient's board implements governance decisions about the protocol's parameters and service provider, and spends its own funds within its own purpose; a vote cannot direct those funds.

The one capability retained on-chain in perpetuity is the **narrow unlawful-content-removal** power ([§ Emergency Multisig](#emergency-multisig)). It discharges a permanent, time-critical legal duty, is scoped to blocking specific unlawful content, and touches no economic, fund or governance lever. Final calibration of this compliance boundary is subject to the counsel review required before deployment ([§ Consequences](#consequences)).

### Governable Parameters with Safety Bounds

All economic parameters are governable within hardcoded safety bounds. The bounds are immutable: even a governance attack cannot set a parameter outside its range. [ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics) lists every parameter, its launch value and its bounds. [ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters) covers the burn.

#### Other protocol parameters

The multiaddr size and the per-namespace origin count are contract constants, not parameters ([ADR 016 § Tunable Economics](016-contract-interactions.md#tunable-economics)). `PaymentPool` has no governance parameters: its dispute window and operator share are immutables of each deployment. There is no settlement-time fee skim or discount-stake mechanic. The only TOKEN-side requirement on operators is the deposit ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)).

**No protocol treasury.** `FeeRouter` holds the service fee only until the next `forward`, which any account can call, and it can pay only the fee recipient. Governance therefore has no treasury to spend: the one lever over that balance is a fee-recipient change, which is a sensitive proposal. The fee recipient is never the Timelock: the deploy refuses it, and `setFeeRecipient` refuses its caller. Every proposal executes through the Timelock, so a call that moves USDC out of the Timelock targets the USDC contract and is an ordinary proposal. The emergency multisig has no fund-movement authority ([§ Emergency Multisig](#emergency-multisig)).

**Safety bound rationale:**

- **Grace window per payment chain.** The `disputeWindow` of each pool is an immutable set per deployment. It must stay above that chain's censorship window, so censorship cannot burn the whole window. A window that is too long locks owner funds for too long ([ADR 003 § L2 sequencer censorship](003-payments.md#l2-sequencer-censorship)).
- **Max origins per namespace, constant 10.** It prevents storage-cost griefing and bounds the gas of the seat lists that nodes read.
- **`k` step 50%–120% per epoch, no fixed range.** TOKEN's price can move by orders of magnitude, so a fixed range would block a needed correction. The step limit keeps the seat price smooth. A fall in `k` is fast, because a high seat price hits every operator at once. A rise is slow, so the seat never jumps on operators that planned around it ([ADR 042 § k](042-participation-and-capacity-burn.md#k)).
- **`minDeclaredMbps` 100–1000.** The floor sets the least an identity pays. A raise reaches only new runs, so no participating operator's charge changes.
- **`age_ramp_months` 1–24.** The age ramp defends against "buy your way to instant governance" attacks. 1 month is the operational floor. 24 months delays hostile-fleet votes, while legitimate new operators still reach full weight in a reasonable time. The ramp counts only capacity that the operator paid for during continuous participation ([ADR 036 § Behaviors that follow from the formula](036-capacity-voting-weight.md#behaviors-that-follow-from-the-formula)).
- **Per-operator voting cap, decrease-only within 1%–10%.** The cap launches at its 10% ceiling and governance can only lower it, so it only ever decentralizes vote weight. Launching at the ceiling keeps quorum reachable while the operator set is thin. The 1% floor keeps any single operator's vote from vanishing. Lowering the cap is the first tightening lever if concentration warrants ([ADR 036 § Concentration](036-capacity-voting-weight.md#concentration)).

### Foundation

`FOUNDATION_ROLE` is held by the multisig of the legal representative. It is declared once in `GovernedAccessControl`. `GOVERNANCE_ROLE` administers it, so replacing the holder is a `grantRole` or `revokeRole` proposal, which is sensitive. The holder can renounce the role.

The foundation holds the legal and operational levers that no operator vote should move:

- `ContentBlacklist.registerRegionalBody` and `deregisterRegionalBody`.
- `OriginAssignment.setVettingPolicy`, the foundation branch of `removeOrigin` and the foundation branch of `liftSuspension`.
- `setCurrentTermsHash` on `OperatorRegistry`.
- The admin of `EMERGENCY_ROLE` on `OriginAssignment`, the admin of `VETTER_ROLE` on `ManualVettingPolicy`, and the admin of `PAUSER_ROLE` on `OperatorRegistry` and `FeeRouter`.

The foundation cannot set a fee recipient, change a burn or vote parameter, or move funds. `setFeeRecipient` stays with `GOVERNANCE_ROLE`, so the foundation cannot set its own payee. The deployer holds `FOUNDATION_ROLE` only during the deploy.

#### Replacing the foundation

After the transition, one legal entity is both the foundation and the fee recipient, because the service fee pays for the foundation's duties. A proposal that replaces one of them replaces both, with the same successor. Its announcement ([§ Canceller](#canceller)) names the successor and publishes:

- **Legal entity.** The registration of the successor and the name of its legal representative.
- **Due diligence.** A report by an independent professional firm on the successor, its owners and its funding.
- **Duties.** The published standard terms for the duties of both roles, signed by the successor. No other signature is necessary, so the current foundation cannot block a successor.
- **Handover.** A plan for the open takedown cases, the records and the multisig signers.

The 30-day notice gives time for this legal work. In that time the canceller multisig checks that the documents are complete and contacts the successor about each gap. It does not judge the merits of the successor. That is the decision of the vote. A gap that it does not raise before the vote opens is not a ground to cancel.

A move to a new address of the same legal entity needs only the notice.

### Emergency Multisig

This section is the canonical home of the emergency multisig.

- 3-of-5 multisig with known, trusted, geographically and organizationally diverse signers, separate from the bootstrap multisig and the canceller multisig. On Ethereum the deploy refuses an emergency multisig that is the deployer or holds no code. The same multisig is the immutable `pauser` of each payment-chain `PaymentPool`.
- Capabilities (exhaustive list):
  1. **Pause contracts.** Halt new intake and serving for exploit response and critical bug mitigation. A pause never halts an exit. A paused `OperatorRegistry` still accepts `fund`, `withdraw`, `rejoin` and `deregisterNode`, so no operator lapses or loses its deposit because of a pause ([ADR 042 § Pause](042-participation-and-capacity-burn.md#pause)). A paused `PaymentPool` blocks only `openPool` and `topUp`, so a captured pauser cannot trap client deposits.
  2. **Namespace suspension.** Suspend one namespace with `OriginAssignment.suspendNamespace(namespaceId, noticeDigest)` ([ADR 011 § Namespace suspension](011-content-takedown.md#namespace-suspension)). While suspended, its origin seats do not count, so no node accepts its origin attestations. The suspension lapses after 14 days. The multisig can suspend each namespace once. Only governance can keep a namespace off the network longer. Governance or the multisig can lift a suspension at any time, and a lift does not grant a second suspension. Each suspension commits to a notice document through `noticeDigest`. The multisig holds this power through `EMERGENCY_ROLE`, which the foundation administers.
- It cannot change parameters, move funds, grant roles, hold a role on `ContentBlacklist`, or bypass governance for non-emergency actions.
- **The emergency authority sunsets by capability.** Some emergency powers discharge time-bound launch risk, and others discharge permanent legal duties, so the contracts give them independent lifetimes.
  - **The exploit-response pause sunsets hard.** Every pausable contract inherits `SunsettingPausable`, which fixes `pauseDeadline = block.timestamp + 365 days` as an immutable at construction. After the deadline `pause()` reverts `PauseExpired` for every caller, governance included, and `paused()` returns false, so a pause in force ends at the deadline. Governance cannot extend the deadline. Post-sunset exploit response deploys a new contract version through the governance path.
  - **Unlawful-content removal does not sunset.** Namespace suspension discharges a permanent, time-critical legal duty: a removal order can carry a clock that the ~10-day governance cycle cannot meet. The authority is narrow: one suspension per namespace, for a fixed 14-day term, with no parameter, fund or governance power. It lives on the non-pausable `OriginAssignment`. A wrongful suspension ends through `liftSuspension`. The legal entity that holds this authority and its appeal duties are specified in `internal/Legal/entity-structure-design.md` § Pattern A.
  - The regional notice lists on `ContentBlacklist` are not pausable, and they are not an emergency power.

## Consequences

### Positive

- Hardcoded safety bounds on all governable parameters limit the damage a governance attack can cause.
- The emergency multisig gives rapid exploit response without unilateral control over funds or parameters.
- The governance handoff is irreversible. After it, only operator votes schedule changes. The canceller multisig can stop a queued operation on narrow, published grounds, and cannot propose or execute.
- Sensitive proposals need a two-thirds majority, a 20% quorum in votes for and a 7-day delay, so a narrow capture cannot quickly change the fee recipient, the roles or the governance machinery.
- The protocol-wide pause expires. The only permanent on-chain emergency authority is the narrow unlawful-content-removal power.
- The bootstrap-multisig phase prevents a hostile takeover during the thin-operator-set launch window without locking operators out of governance.
- Operator-only DAO voting enforces the consumed-input regulatory posture. The immutable `operatorBps` protects operator revenue at the contract level.

### Negative

- Capacity-weighted governance shifts capture risk from large TOKEN holders to operators that pay the burn for large capacity. Safety bounds cannot prevent rent-seeking within allowed ranges. The per-operator cap and the age ramp partly mitigate concentration, and the cap may need tightening during early mainnet ([ADR 036 § Risks](036-capacity-voting-weight.md#risks)).
- Weight is bought with burned TOKEN, and nothing on the chain checks that declared capacity is real ([ADR 036 § Buying weight](036-capacity-voting-weight.md#buying-weight)).
- Non-emergency governance takes about 10 days, and about 15 days for a sensitive proposal.
- Governance participation typically skews low. The 4% quorum may be hard to reach consistently, and the 20% sensitive quorum harder still.
- Non-operator TOKEN holders, including investors, team and vesting recipients, have zero DAO vote unless they also operate a node. This narrows the political base of the DAO ([§ Investor disposition](#investor-disposition)).
- The canceller multisig is a residual off-chain-governed check. Its grounds are bound in the holder's articles, not in the contract, and every cancellation is public.
- The permanent unlawful-content-removal power is a residual centralization surface, bounded to one suspension per namespace for a fixed term with no fund movement ([ADR 011 § Namespace suspension](011-content-takedown.md#namespace-suspension)). Counsel must confirm at deployment that a perpetual narrow compliance capability is distinguishable from managerial control.
