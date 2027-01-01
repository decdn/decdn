# Appendix: Governance Chain and Payment Chain Admission

> **This is an appendix, not a core protocol ADR.** The protocol has two tiers. The governance chain is Ethereum L1. A payment chain is any chain that meets the admission rule below. [ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers) defines the tiers. [ADR 003](003-payments.md#adr-003-payment-model) defines the payment model that runs on payment chains.

## Governance chain

Ethereum L1 holds TOKEN, the operator deposits in `OperatorRegistry`, governance, and `FeeRouter`, which pays the fee recipient. Payments are chain-neutral, so the trust root does not depend on any one payment chain.

Operators pay L1 gas for `registerNode`, `fund`, `withdraw`, `declareMbps`, `migrate` and votes. The first call in an epoch also appends the epoch to the rate index ([ADR 042 § The rate index and the lazy charge](042-participation-and-capacity-burn.md#the-rate-index-and-the-lazy-charge)). These are one-time or rare actions. `decdn node deposit fund` funds 26 epochs at a time by default, so the gas stays small next to the burn. The frequent actions, payment and redemption, run on the payment chains, where gas is cheap. Operators need gas on each payment chain where they redeem.

## Payment chain admission

A chain is a payment chain when it meets all four rules:

1. It runs the EVM.
2. It has native USDC with 6 decimals in its ERC-20 interface. The pool uses only that interface, never a native-currency balance. Bridged USDC.e is not admitted.
3. It supports Circle CCTP V2, and it is not the governance chain. CCTP refuses a burn to its own chain.
4. Its censorship window is shorter than the pool's `disputeWindow` ([ADR 003 § L2 sequencer censorship](003-payments.md#l2-sequencer-censorship)). On a rollup, that window is the forced-inclusion delay. On a layer 1, it rests on the validator set.

The ADRs hold the rule, not a list of chains. Pool constants are set per deployment and live in the deployment manifests. Governance holds no list of pools, because a sweep earns no vote weight ([ADR 016 § Bridge variants](016-contract-interactions.md#bridge-variants)).

## Sweep cost

Each redemption on a payment chain adds one write that accrues the protocol share to `unsweptFees`. Whoever calls `sweep` pays the sweep gas on the payment chain. Whoever calls `receiveMessage` and `forward` pays that gas on the governance chain. Against the CCTP contracts on Ethereum, a receive costs about 171,000 gas and a forward about 68,000 gas, or 51,000 when the fee recipient already holds USDC. All three calls are permissionless. At ordinary gas prices, `MIN_SWEEP` keeps each receive worth its gas. When gas on the governance chain is expensive, a receive can cost more than a sweep of `MIN_SWEEP` carries. A sweep message does not expire, so the receive can wait for a lower gas price. One `forward` serves several receives ([ADR 003 § FeeRouter Integration](003-payments.md#feerouter-integration)).

A standard CCTP transfer from an L2 reaches Ethereum in about 15 to 20 minutes. A standard-transfer message carries no expiration, so any party can receive an attested sweep at any later time. Circle can pause message receipt. That is the same trust root as USDC itself.

[ADR 026](026-tokenomics.md#adr-026-tokenomics) adds one gate. Measure it in integration testing before mainnet.

1. **Per-redemption gas overhead.** The fee-accrual write MUST keep aggregate per-redemption gas within the operator P&L bounds of [ADR 026 § Operator economics](026-tokenomics.md#operator-economics).
