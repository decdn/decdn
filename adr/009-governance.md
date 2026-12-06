# ADR 009: Governance Model

**Status:** Draft

## Context

[ADR 026](026-tokenomics.md#adr-026-tokenomics) defines the tokenomics model. The governance-relevant primitives are:

1. `OperatorRegistry` holds each operator's TOKEN deposit, burns `d × k × totalSupply` from it each epoch, and exposes `participatingSince(operator)` as the source of the `age_ramp` tenure factor ([ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)).
2. The governance-chain `FeeRouter` receives sweeps from payment-chain pools and pays each swept service fee to the fee recipient. Its per-operator `bytesPerEpoch` accounting is the source of served-bytes voting weight ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight)).

Governance is a separate concern: how protocol parameters change, who can change them, and which safety mechanisms exist. The governance contracts (`DecdnGovernor`, `TimelockController`) ship in the day-one single-audit-pass surface ([ADR 016 § Contract Inventory](016-contract-interactions.md#contract-inventory)). What differs by phase is the governance process, not the contract surface. In the PoC, a single admin key changes parameters. At launch, a bootstrap multisig schedules changes while the operator set is too thin for operator-weighted DAO voting to be safe. When the bootstrap multisig judges the operator set broad enough, it executes a one-shot transition to operator-weighted DAO governance.

This ADR covers:

1. The PoC governance model (admin key)
2. The bootstrap-multisig phase (first 6–12 months post-launch, until the operator set is large enough)
3. The production governance model (OpenZeppelin Governor with served-bytes weight)
4. Sensitive proposals and the canceller multisig
5. Governable parameters and their hardcoded safety bounds
6. Emergency multisig design

## Decision

### PoC: Admin Key

A single deployer address (EOA or multisig) has admin rights on all contracts. It can update any parameter. There is no voting and no timelock.

### Bootstrap-multisig phase

Post-launch, the voting set is narrow (likely <50 participating operators in the first 6–12 months). Served-bytes-weighted DAO voting at that size risks a hostile takeover through a cheap operator fleet. The multisig takes the PoC admin key's place in this phase and operates the protocol within the safety bounds in [§ Governable Parameters with Safety Bounds](#governable-parameters-with-safety-bounds).

**Composition.** 5-of-9 multisig (separate from the [emergency multisig](#emergency-multisig)) with geographically and organizationally diverse signers. Signer set publicly disclosed.

**Capabilities.** All parameter updates within the safety bounds, scheduled through the Timelock with its 48-hour delay: `OperatorRegistry.scaleK` and `setMinDeclaredMbps`, the `FeeRouter` setters, the `DecdnGovernor` setters, and the other setters in [§ Governable Parameters with Safety Bounds](#governable-parameters-with-safety-bounds).

**Mechanism.** The multisig never holds `GOVERNANCE_ROLE` on the role-gated contracts. The `TimelockController` holds it from deployment onward, in this phase and in production alike. This puts the Timelock delay on every parameter change, whoever requested it. The bootstrap phase confines the right to schedule. `DeployProtocol` (run with `BOOTSTRAP_MULTISIG` set) grants the bootstrap multisig the Timelock's `PROPOSER_ROLE` and `CANCELLER_ROLE`, and grants `DecdnGovernor` neither. No operator vote can reach execution while the voting set is too thin to be safe. `DecdnGovernor.propose` reverts `GovernorNotProposer` until the Governor holds the Timelock's `PROPOSER_ROLE`, so no proposal from the thin early electorate waits to execute after the transition. The Governor is deployed and its vote-weight sources are wired at deployment (`FeeRouter.bytesInWindow` and `OperatorRegistry.participatingSince`, [ADR 036 § Formula](036-served-bytes-voting-weight.md#formula)). On Ethereum mainnet the deploy reverts `BootstrapMultisigRequired` without `BOOTSTRAP_MULTISIG`, because the Governor would otherwise be proposer at genesis while its proposal threshold and quorum are zero. On a testnet, a deploy without `BOOTSTRAP_MULTISIG` skips the phase and seats the Governor as proposer at genesis.

**Transition.** The bootstrap-multisig phase ends when the bootstrap multisig schedules a single Timelock batch. It is a manual decision. The multisig takes it when it judges the operator set broad and diverse enough for operator-weighted DAO voting. It publishes the evidence it weighs, for example how many independent operators have participated for several months and how much traffic they carry. No threshold on operator count or declared capacity triggers it, because anyone can declare capacity to cross such a threshold and leave after the handover. There is no bespoke contract: the batch targets the `TimelockController` itself, which administers its own roles. `contracts/script/TransitionToGovernor.s.sol` prints the exact `scheduleBatch` / `executeBatch` calldata and refuses to emit a batch against a chain that is not mid-bootstrap. The batch has five legs, in this order:

1. Grant `PROPOSER_ROLE` to `DecdnGovernor`.
2. Grant `CANCELLER_ROLE` to `DecdnGovernor`.
3. Revoke `PROPOSER_ROLE` from the bootstrap multisig.
4. Revoke `CANCELLER_ROLE` from the bootstrap multisig.
5. Grant `CANCELLER_ROLE` to the canceller multisig ([§ Canceller](#canceller)).

The script takes the canceller multisig as `CANCELLER_MULTISIG` and refuses an address that holds no code. The canceller grant comes last, so it holds also when the canceller multisig is the bootstrap multisig. `executeBatch` runs all five legs in one transaction. No standing party can reverse the transition. Executing the batch strips the bootstrap multisig's `PROPOSER_ROLE`, so it can no longer schedule anything, including a proposal that restores itself. Only the DAO could re-grant the role, by its own vote, and that vote is a sensitive proposal.

**Duration.** About 6–12 months expected. The multisig executes the transition when it judges the operator set ready, not on a fixed calendar.

### Production: Operator-Weighted DAO Governance

Governance runs on OpenZeppelin `Governor` on the governance chain (Ethereum L1, [ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)). It sources voting weight from the governance-chain `FeeRouter` served-bytes accounting (fed by sweeps) and `OperatorRegistry` participation data ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight)):

| Parameter | Value |
| --- | --- |
| Voting source | `FeeRouter.bytesInWindow(operator, endEpoch, windowEpochs)`, each epoch clamped to `OperatorRegistry.declaredMbpsAtEpoch`, per-operator-capped, multiplied by `age_ramp` from `OperatorRegistry.participatingSince(operator)`. Full formula in [ADR 036 § Formula](036-served-bytes-voting-weight.md#formula) |
| Voting weight | `min(served_bytes_window(op), share cap) × age_ramp(op)`: zero at registration; ramps with served bytes and tenure jointly |
| Voting delay | 1 day between proposal creation and the vote snapshot |
| Proposal threshold | 0.1% of total voting weight at proposal snapshot |
| Voting period | 7 days |
| Quorum | 4% of total voting weight at proposal snapshot, in votes for and abstain. A sensitive proposal needs 20% in votes for ([§ Sensitive proposals](#sensitive-proposals)) |
| Timelock | 48 hours between vote passing and execution; 7 days for a sensitive proposal |
| Per-operator voting cap | 10% of total voting weight (applied against the bytes-weighted total); launches at the 10% ceiling and only ever decreases |
| Vote delegation | EIP-712 signed delegation (Governor Bravo pattern): voting power is delegable; the deposit is not |

The clock is timestamp-based (ERC-6372 `mode=timestamp`) to align with `FeeRouter`'s epoch-keyed accounting (epoch length immutable, 1 week, [ADR 016 § Contract: FeeRouter](016-contract-interactions.md#contract-feerouter)). The Governor computes voting weight from `FeeRouter`'s `bytesInWindow` / `totalBytesInWindow` helpers and `OperatorRegistry.participatingSince` directly, not through an `IVotes`/IERC-5805 surface. It supplies the vote source, quorum and per-operator cap as thin overrides, not through OZ's `GovernorVotes` / `GovernorVotesQuorumFraction` modules.

**Timelock plumbing.** `DecdnGovernor` takes the Timelock in its constructor as an immutable. Every proposal needs queuing, and the Governor schedules it as one Timelock batch. A queued proposal follows its Timelock operation: pending reads `Queued`, done reads `Executed`, and a cancellation in the Timelock reads `Canceled`. The Governor has no timelock setter. `relay` reverts `RelayDisabled`, so a proposal acts only through the Timelock.

Quorum and proposal threshold are calibrated against `FeeRouter.totalBytesInWindow(endEpoch, windowEpochs)`: the unramped sum of credited bytes across all operators over the trailing window, each operator's epoch bytes clamped to its declared capacity. They are not calibrated against TOKEN supply or against the per-operator-capped weighted total. The unramped total is a tractable upper bound for the capped-and-ramped sum, which would cost O(operators × N) to compute. The resulting quorum and threshold are mildly conservative. Voting weight tracks operator service delivery, not passive holdings.

**Non-operator TOKEN holders carry zero voting weight.** Traders, passive holders, vesting recipients (Core Contributors, Advisors, Seed, Private, Treasury, Public Sale, Airdrop / Testnet, Marketing), and any holder that does not participate as an operator have no vote. Per [ADR 026 § Governance](026-tokenomics.md#governance), passive holding earns nothing: neither revenue nor governance privilege.

#### Non-operator holder protection

The operator guarantee is contract-level. Each `PaymentPool` fixes `operatorBps` as an immutable, so governance cannot lower the operator's share of a redemption ([ADR 026 § Fee split](026-tokenomics.md#fee-split)). The payment path from each pool to `FeeRouter` is immutable. Governance chooses only who receives the service fee from then on, through a sensitive proposal. Through an ordinary proposal, it also chooses which `PaymentPool` deployments earn vote credit ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)). No vote reaches money already paid.

#### Investor disposition

The entity design already excludes investors and other non-operator holders from DAO voting by structure. DAO governance is permissionless and no-KYC, with investor influence routed to the Labs (C-Corp) equity layer (Series A+ board seats, standard preferred-stock protective provisions, indirect TOKEN exposure through Labs' allocation).

DAO voting is restricted to operators. Term-sheet language for Private Investors should not promise a passive-governance path, because that was never a designed-in investor right.

Any TOKEN holder that also operates a node votes like any other operator. This path is open to investors, team, treasury and seed equally.

### Sensitive proposals

A proposal is sensitive when it changes who is paid the service fee or who may act on the protocol. `DecdnGovernor.propose` classifies each proposal from its calls and emits `SensitiveProposal(proposalId)` for a sensitive one. `isSensitive(proposalId)` returns the class. A proposal is sensitive when any of its calls:

- targets the `TimelockController`;
- targets `DecdnGovernor`, except `setVoteCapBps`;
- calls `setFeeRecipient(address)` on any target;
- calls `grantRole`, `revokeRole` or `renounceRole` on any target, except for `VETTER_ROLE`;
- calls `registerRegionalBody(bytes32,address)` or `deregisterRegionalBody(bytes32)` on any target. These grant and revoke a role inside `ContentBlacklist`.

Three kinds of call stay ordinary. A cut to the vote cap can only spread votes, because the cap only decreases. A `VETTER_ROLE` change on the origin vetting policy reaches no further than a new vetting policy would, and compliance needs it fast. A `setKnownPool` call changes which `PaymentPool` deployments earn vote credit. It does not change who is paid or who may act: every sweep pays the fee recipient whether or not its deployment is listed. A new payment chain must also be listed without the wait of a sensitive proposal. All other parameter changes, `scaleK` and `setMinDeclaredMbps` included, are ordinary.

A sensitive proposal passes only when:

- **Majority.** `for ≥ 2/3 × (for + against + abstain)`, and `for > 0`.
- **Quorum.** Votes for reach 20% of the window's credited bytes (`totalBytesInWindow` at the snapshot), five times the ordinary 4% base.
- **Delay.** The Governor schedules it with a Timelock delay of `max(minDelay, 7 days)` (`SENSITIVE_DELAY`).

The Timelock and the Governor are the levers that could bypass every other rule, so a change to either is sensitive. `relay` is disabled and the Governor has no timelock setter, so no ordinary proposal reaches the Timelock through the Governor. Until a fee-recipient change passes, every credited byte bought through a direct `FeeRouter` deposit pays its fee to the current recipient.

### Canceller

After the transition, the canceller multisig holds the Timelock's `CANCELLER_ROLE` beside `DecdnGovernor` ([§ Bootstrap-multisig phase](#bootstrap-multisig-phase)). Before the transition, the bootstrap multisig holds it.

- **Power.** It cancels a queued Timelock operation while the operation waits for its delay.
- **Limits.** It cannot propose, schedule or execute anything. It holds no `GOVERNANCE_ROLE`, no pause power and no funds.
- **Rotation.** The role is the Timelock's own. Changing its holder is a call to the Timelock, so it is a sensitive proposal.

On-chain, the role can cancel any queued operation. The legal entity that holds the canceller multisig binds, in its articles, the grounds on which it may cancel:

- a proposal that would break applicable law or the articles;
- a proposal that comes from a demonstrable takeover;
- a sensitive proposal that was not announced: published with its full calls at least 30 days before its vote opens and, for a fee-recipient change, naming a successor that has signed a service agreement for the fee recipient's duties;
- an operation whose execution reverts, for example a `k` step that exceeds its epoch's step limit or whose epoch has passed ([ADR 042 § k](042-participation-and-capacity-burn.md#k)).

It may not cancel an announced sensitive proposal, an ordinary parameter proposal, or a proposal that replaces its own multisig on any other ground. Every cancellation is visible on-chain. The notice rule protects the fee-recipient choice: the payment pointers are immutable, so an announced change gives operators 30 days to see it and vote.

### Governance permanence

The bootstrap → operator-DAO handoff is irreversible ([§ Bootstrap-multisig phase](#bootstrap-multisig-phase)). Once `PROPOSER_ROLE` moves to `DecdnGovernor`, only an operator vote schedules a change. No party can propose, reverse or pre-empt an operator vote. The canceller multisig can only stop a queued operation on the grounds in [§ Canceller](#canceller).

The *Howey* "efforts of others" prong and the "sufficient decentralization" argument for secondary trading depend on no party holding ongoing managerial control over the protocol ([ADR 026 § Governance](026-tokenomics.md#governance), and the entity design in `internal/Legal/entity-structure-design.md` § Pattern A). The canceller cannot direct the protocol. It can only hold back a change that breaks law, comes from a takeover, skips the notice period or would revert.

What a vote decides is bounded. Governance sets the protocol's parameters inside the safety bounds and chooses the fee recipient from then on. Governance holds no funds. The fee recipient's board implements governance decisions about the protocol's parameters and service provider, and spends its own funds within its own purpose; a vote cannot direct those funds.

The one capability retained on-chain in perpetuity is the **narrow unlawful-content-removal** power ([§ Emergency Multisig](#emergency-multisig)). It discharges a permanent, time-critical legal duty, is scoped to blocking specific unlawful content, and touches no economic, fund or governance lever. Final calibration of this compliance boundary is subject to the counsel review required before deployment ([§ Consequences](#consequences)).

### Governable Parameters with Safety Bounds

All economic parameters across the protocol are governable within hardcoded safety bounds. Safety bounds are immutable: even a governance attack cannot set parameters outside these ranges.

#### Fee recipient (per [ADR 026 § Fee split](026-tokenomics.md#fee-split))

| Parameter | Contract | Rule |
| --- | --- | --- |
| `feeRecipient` | `FeeRouter` | Never zero. Never the Timelock. `setFeeRecipient` is a sensitive proposal |
| `operatorBps` | each `PaymentPool` | Immutable per pool; 9000 in the reference deployment |
| Known pools | `FeeRouter` (`setKnownPool`) | An ordinary proposal. Only a sweep from a known pool earns vote weight ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)) |

#### Burn and governance parameters (per [ADR 042 § Parameters](042-participation-and-capacity-burn.md#parameters))

| Parameter | Default | Min | Max |
| --- | ---: | ---: | ---: |
| `k` (burn share per Mbps per epoch, `scaleK`) | `LAUNCH_K` | above 0; 50% of `k` at epoch start, per epoch | 120% of `k` at epoch start, per epoch |
| `minDeclaredMbps` | 100 | 100 | 1000 |
| `age_ramp_months` | 6 | 1 | 24 |
| Per-operator voting cap | 10% | 1% | 10% |
| `windowEpochs` (served-bytes trailing window, on `FeeRouter`) | 13 | 4 | 26 |
| `deliveryFloor` (USDC micro-units per MiB of weight, on `FeeRouter`) | 1 | 1 | 1000 |

`k` has no fixed range. `scaleK(bps, epoch)` must name the current epoch, and the result must stay within 50% to 120% of `k` at the start of that epoch ([ADR 042 § k](042-participation-and-capacity-burn.md#k)). A raise of `minDeclaredMbps` reaches only operators that join after it ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)). The per-operator voting cap launches at its 10% ceiling and is decrease-only within `[1%, 10%]`; it is the primary defense against bytes-weighted concentration per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). The `windowEpochs` bounds are pinned in [ADR 036 § Governable parameters with safety bounds](036-served-bytes-voting-weight.md#governable-parameters-with-safety-bounds): below 4 epochs (~1 month) vote weight is too reactive to single-burst wash trading; above 26 epochs (~6 months) the trailing window lags actual operator-set composition and `DecdnGovernor._getVotes` cold-SLOAD gas rises to ~55K per voter per `castVote`.

#### Other protocol parameters

| Parameter | Contract | Min | Max |
| --- | --- | --- | --- |
| Multiaddr update cooldown | OperatorRegistry | 0 (disabled) | 86400 seconds (1 day) |
| Max multiaddr size | OperatorRegistry | 64 bytes | 1024 bytes |
| Max origins per namespace | OriginAssignment | 1 | 50 |
| Max namespaces per publisher | PublisherRegistry | 1 | 1000 |

`PaymentPool` has no governance parameters. Its dispute window and operator share are immutables fixed per deployment (the payment-chain admission rule is in [ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)). There is no settlement-time fee skim or discount-stake mechanic on the payment contract. The only TOKEN-side requirement on operators is the deposit ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)).

The 7-day voting period balances responsiveness with participation. Combined with the 1-day voting delay and the 48-hour timelock, the total governance delay is ~10 days minimum, longer than the standard OpenZeppelin Governor defaults, reflecting operator-class participation cadence. A sensitive proposal takes at least ~15 days.

The burn parameters are defined in [ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn); the fee recipient in [ADR 026 § Fee split](026-tokenomics.md#fee-split). Payment pool mechanics are defined in [ADR 003](003-payments.md#adr-003-payment-model). This ADR defines the governance mechanism that controls them.

**No protocol treasury.** No protocol contract holds the service fee: `FeeRouter` pays it to the fee recipient in the call it arrives. Governance therefore has no treasury to spend. The fee recipient is never the Timelock. Every proposal executes through the Timelock. A call that moves USDC out of the Timelock targets the USDC contract, so it is an ordinary proposal. The deploy refuses the Timelock as the fee recipient (`FeeRecipientIsTimelock`). `setFeeRecipient` refuses its caller, which is the Timelock (`RecipientIsGovernance`). The emergency multisig has no fund-movement authority ([§ Emergency Multisig](#emergency-multisig)).

**Safety bound rationale:**

- **Grace window per payment chain:** The `disputeWindow` of each pool is an immutable set per deployment. It must stay above that chain's censorship window so censorship cannot burn the whole window. A window that is too long locks owner funds for an unacceptably long period. See [ADR 003](003-payments.md#adr-003-payment-model).
- **Max origins per namespace 1–50:** Upper bound prevents storage-cost griefing and unbounded gas in `getOrigins` view calls.
- **Max namespaces per publisher 1–1000:** Anti-squatting limit.
- **`k` step 50%–120% per epoch, no fixed range:** TOKEN's price can move by orders of magnitude, so a fixed range would block a needed correction. The step limit keeps the seat price smooth. A fall in `k` is fast (tenfold in 4 epochs), because a high seat price hits every operator at once. A rise is slow (tenfold in 13 epochs), so the seat never jumps on operators that planned around it.
- **`minDeclaredMbps` 100–1000:** The floor sets the least an identity pays. A raise reaches only new runs, so no participating operator's charge changes.
- **`age_ramp_months` 1–24:** The age ramp defends against "buy your way to instant governance" attacks. 1 month is the operational floor; 24 months is high enough to delay hostile-fleet votes but low enough that legitimate new operators reach full weight in a reasonable time. The ramp counts only continuous participation. A lapse, deregistration or `migrate` ends the run, and the next run restarts the ramp ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)).
- **Per-operator voting cap, decrease-only within 1%–10%:** The cap launches at its 10% ceiling and governance can only lower it, so it only ever decentralizes vote weight. Launching at the ceiling keeps quorum reachable while the operator set is thin. The 1% floor prevents governance from making any single operator's vote vanishingly small. Real CDN traffic skews power-law, so lowering the cap toward its 1% floor is the first tightening lever if observed concentration warrants per [ADR 036 § Threat Model — Concentration](036-served-bytes-voting-weight.md#concentration).
- **`windowEpochs` 4–26:** The trailing-window length over which served bytes are summed for voting weight. Below 4 epochs (~1 month) vote weight is too reactive to single-burst wash trading and statistically thin for small operators; above 26 epochs (~6 months) the trailing window lags actual operator-set composition and `_getVotes` cold-SLOAD gas rises to ~55K per voter per `castVote`. Per [ADR 036 § Governable parameters with safety bounds](036-served-bytes-voting-weight.md#governable-parameters-with-safety-bounds).

### Emergency Multisig

- 3-of-5 multisig with known, trusted signers (separate from the bootstrap-governance multisig and the canceller multisig). On Ethereum the deploy refuses an emergency multisig that is the deployer or holds no code; testnet deploys may seat the deployer. The same multisig is the immutable `pauser` of each payment-chain `PaymentPool`. That pauser blocks only `openPool` and `topUp`.
- Capabilities (exhaustive list):
  1. **Pause contracts:** halt new intake and serving for exploit response and critical bug mitigation. Pause never halts an exit. A paused `OperatorRegistry` still accepts `fund`, `withdraw`, `rejoin` and `deregisterNode`, so no operator lapses or loses its deposit because of a pause ([ADR 042 § Pause](042-participation-and-capacity-burn.md#pause)). A paused `PaymentPool` still accepts `reclaim`, `closePool`, `redeemMany` and `sweep`, so a captured PAUSER cannot trap client deposits.
  2. **Namespace suspension:** suspend one namespace with `OriginAssignment.suspendNamespace(namespaceId, noticeDigest)` (see [ADR 011 § Namespace suspension](011-content-takedown.md#namespace-suspension)). While the namespace is suspended, its origin seats do not count, so no node accepts its origin attestations. The suspension lapses after 14 days. The multisig can suspend each namespace one time only. Only governance can keep a namespace off the network longer. Governance or the multisig can lift a suspension at any time. A lift does not give the multisig a second suspension of that namespace. Each suspension commits to a notice document through `noticeDigest`. The multisig holds this power through `EMERGENCY_ROLE` on `OriginAssignment`. Governance administers that role, so governance assigns and rotates the holder.
- Cannot change parameters, withdraw funds, or bypass governance for non-emergency actions
- Used for exploit response, critical bug mitigation, and time-critical removal of unlawful content when the publisher does not withdraw it
- Sunset (capability-split): the emergency authority sunsets **by capability**, because some emergency powers discharge time-bound launch risk while others discharge permanent legal duties. The two are decoupled at the contract layer rather than sharing one deadline.
  - **Exploit-response pause sunsets hard.** `pauseDeadline` is fixed at each contract's own construction time (`block.timestamp + 365 days`) as an immutable value; after the deadline `pause()` reverts with the custom error `PauseExpired`. A pause in force at the deadline also ends: after the deadline `paused()` returns false, so every pause-gated function runs again without an `unpause()` call. The pause is a protocol-wide brake, the most centralization-sensitive emergency power, so it is the capability that expires, for every caller including governance itself: there is no role carve-out on the deadline, so a timelock/governance `pause()` reverts identically once the window closes. Post-sunset exploit response routes through deploying a new contract version with a fresh deadline via the standard timelock + governance upgrade path. Governance cannot modify the immutable deadline, so the sunset cannot be silently extended.
  - **Unlawful-content removal does not sunset.** Namespace suspension (`suspendNamespace`) discharges a permanent legal duty: the removal of court-ordered, sanctions-driven and other unlawful content. That duty has no expiry and is time-critical, because a removal order can carry a clock that the ~10-day governance cycle cannot meet. The authority is narrow. It suspends one namespace once, for a fixed 14-day term, and nothing else. It has no parameter, fund-movement or governance-veto power, so a permanent grant does not re-centralize protocol control. A wrongful suspension ends through `liftSuspension` (see [ADR 011 § Namespace suspension](011-content-takedown.md#namespace-suspension)). The legal entity that holds this authority and its appeal-override duties are specified in `internal/Legal/entity-structure-design.md` § Pattern A.
  - **Contract-layer enforcement.** Every pausable protocol contract inherits a shared `SunsettingPausable` base that fixes `pauseDeadline = block.timestamp + 365 days` as an immutable at its own construction and reverts `PauseExpired` from `pause()` once that deadline passes. The base overrides `paused()` to return false once that deadline passes, so a pause in force cannot outlive the sunset. Namespace suspension carries no such deadline. It lives on the non-pausable `OriginAssignment`, so the suspension path and the pause path hold independent lifetimes by construction. The regional notice lists on `ContentBlacklist` are not pausable either, and they are not an emergency power.
- Signers should be geographically and organizationally diverse

## Consequences

### Positive

- Hardcoded safety bounds on all governable parameters limit the damage a governance attack can cause.
- Emergency multisig provides rapid exploit response without giving any party unilateral control over funds or parameters.
- The governance handoff is irreversible. After it, only operator votes schedule changes. The canceller multisig can stop a queued operation on narrow, published grounds, and cannot propose or execute.
- Sensitive proposals need a two-thirds majority, a 20% quorum in votes for and a 7-day delay, so a narrow capture cannot quickly change the fee recipient, the roles or the governance machinery.
- Capability-split sunset: the protocol-wide pause expires, while the only permanent on-chain emergency authority is the narrow unlawful-content-removal power.
- The bootstrap-multisig phase prevents a hostile takeover during the thin-operator-set launch window without locking the operator set out of governance forever.
- Operator-only DAO voting structurally enforces the consumed-input regulatory posture; operator revenue is protected at the contract level by the immutable `operatorBps`.
- PoC can operate with a simple admin key; the governance contracts ship day-one in the single-audit-pass surface ([ADR 016](016-contract-interactions.md#adr-016-smart-contract-interaction-model)).

### Negative

- Served-bytes-weighted governance shifts capture risk from large TOKEN holders to high-traffic operators. Safety bounds limit damage but cannot prevent rent-seeking within allowed parameter ranges. The 10% per-operator voting cap and the age ramp partly mitigate concentration. Real CDN traffic skews power-law, so the cap may need tightening toward the 1% floor during early mainnet per [ADR 036 § Risks](036-served-bytes-voting-weight.md#risks).
- Served-bytes-weighted voting is gameable by operators self-paying for delivery. The attacker's cost is the service fee on each credited byte, and the attacker must participate. The per-operator cap and `age_ramp` bound the attack. Per [ADR 036 § Threat Model — Wash-trading as vote-buying](036-served-bytes-voting-weight.md#wash-trading-as-vote-buying).
- 1-day voting delay + 7-day voting period + 48-hour timelock means ~10 days minimum to respond to non-emergency issues via governance, and ~15 days for a sensitive proposal.
- Governance participation typically skews low; 4% quorum (against total voting weight) may be difficult to reach consistently, and the 20% sensitive quorum harder still.
- Non-operator TOKEN holders, including investors, team and vesting recipients, have zero DAO vote unless they also operate a node. This narrows the political base of the DAO. See [§ Investor disposition](#investor-disposition).
- The canceller multisig is a residual off-chain-governed check. Its grounds are bound in the holder's articles, not in the contract, and every cancellation is public.
- The permanent on-chain unlawful-content-removal power is a residual centralization surface. It is bounded: it suspends one namespace once for a fixed term, moves no funds, and governance or the emergency authority lifts a wrongful suspension ([ADR 011 § Namespace suspension](011-content-takedown.md#namespace-suspension)). Counsel must confirm at deployment that a perpetual narrow compliance capability is distinguishable from managerial control.
