# Appendix: Governance Chain and Payment Chain Admission

> **This is an appendix, not a core protocol ADR.** The protocol has two tiers. The governance chain is Ethereum L1. A payment chain is any chain that meets the admission rule below. [ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers) defines the tiers. [ADR 003](003-payments.md#adr-003-payment-model) defines the payment model that runs on payment chains.

## Governance chain

Ethereum L1 holds TOKEN, the operator deposits in `OperatorRegistry`, governance, and `FeeRouter`, which pays the fee recipient. Payments are chain-neutral, so the trust root does not depend on any one payment chain.

Operators pay L1 gas for these actions:

- `registerNode` (Ed25519 verification) costs about 1M gas.
- `fund`, `withdraw`, `declareMbps`, `migrate` and votes also run on the governance chain. The first call in an epoch also appends the epoch to the rate index ([ADR 042 § The rate index and the lazy charge](042-participation-and-capacity-burn.md#the-rate-index-and-the-lazy-charge)).

These are one-time or rare actions. `decdn node deposit fund` funds 26 epochs at a time by default, so the gas stays small next to the burn. The frequent actions, payment and redemption, run on the payment chains, where gas is cheap. Operators need gas on each payment chain where they redeem and sweep.

## Payment chain admission

A chain is a payment chain when it meets all four rules:

1. It runs the EVM.
2. It has native USDC with 6 decimals in its ERC-20 interface. The pool uses only that interface, never a native-currency balance. Bridged USDC.e is not admitted.
3. It supports Circle CCTP V2 with hooks.
4. Its censorship window is shorter than the pool's `disputeWindow` ([ADR 003 § L2 sequencer censorship](003-payments.md#l2-sequencer-censorship)). On a rollup, that window is the forced-inclusion delay. On a layer 1, it rests on the validator set.

The ADRs hold the rule, not a list of chains. Pool constants are set per deployment and live in the deployment manifests. A `PaymentPool` deployment's sweeps earn vote weight only after an ordinary proposal lists it as a known pool in `FeeRouter` ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)).

## Sweep cost

Each redemption on a payment chain adds the writes that accrue the protocol share to `pending[operator]`. Whoever calls `sweep` pays the sweep gas on the payment chain. Whoever calls `receiveSweep` pays the receive gas on the governance chain. The operator usually does both, because the sweep carries its vote weight. One sweep carries up to 32 operators, so operators with small shares share one governance-chain receive. The pool sets no floor on a sweep. The caller pays for the sweep and decides when a batch total is worth one receive.

A standard CCTP transfer from an L2 reaches Ethereum in about 15 to 20 minutes. Circle encodes no expiration block in a standard-transfer message (`expirationBlock` is 0), so an attested sweep stays valid until something receives it. Circle does not re-attest a finalized message, and a standard message needs no re-attestation. `CctpSweepReceiver.receiveSweep` is permissionless, so any party can receive a pending sweep at any later time. CCTP nonce tracking makes each sweep credit once. Circle can pause message receipt. That is the same trust root as USDC itself.

[ADR 026](026-tokenomics.md#adr-026-tokenomics) adds one gate. Measure it in integration testing before mainnet.

1. **Per-redemption gas overhead.** The pending-accrual writes MUST keep aggregate per-redemption gas within the operator P&L bounds of [ADR 026 § Operator economics](026-tokenomics.md#operator-economics).
