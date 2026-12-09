# deCDN Contracts

The on-chain surface of deCDN: the operator registry and its per-epoch capacity burn, per-megabyte USDC settlement, capacity-weighted governance, and the content blacklist. Built with [Foundry](https://book.getfoundry.sh). Dual-currency by design: **USDC** for payments, **TOKEN** for participation, burned from each operator's deposit every epoch ([ADR 042](../adr/042-participation-and-capacity-burn.md)). Vote weight comes from the capacity an operator pays the burn for, not from TOKEN balances ([ADR 036](../adr/036-capacity-voting-weight.md)).

This is a standalone Foundry project at the repo root, **excluded from the Cargo workspace**. The ADRs in [`../adr/`](../adr/) are the source of truth for every protocol and economic claim; [ADR 016](../adr/016-contract-interactions.md) is the contract-interaction overview and inventory.

## Contracts

Deployable contracts in [`src/`](src/). `PaymentPool` runs on each payment chain; every other contract runs on the governance chain, Ethereum ([ADR 016 § Deployment Tiers](../adr/016-contract-interactions.md#deployment-tiers)):

| Contract | Purpose | ADR |
|----------|---------|-----|
| `Token` | ERC20 with permit and burn; 1B minted once at genesis, supply only falls | [026](../adr/026-tokenomics.md) |
| `BetaToken` | The closed beta's TOKEN: moves only from the distributor to listed operators, between them and `OperatorRegistry`, and into burns | [042](../adr/042-participation-and-capacity-burn.md) |
| `OperatorRegistry` | NodeId registry and operator TOKEN deposits; burns `max(declaredMbps, floor) × k × totalSupply` per participating operator each epoch, and supplies participation, the per-epoch capacity and the network capacity total that `DecdnGovernor` reads; `poke` settles a lapse | [042](../adr/042-participation-and-capacity-burn.md), [036](../adr/036-capacity-voting-weight.md) |
| `FeeRouter` | Fee-recipient router: `deposit` pays the whole amount to the fee recipient; `setFeeRecipient` (a sensitive proposal) and pause | [026](../adr/026-tokenomics.md), [016](../adr/016-contract-interactions.md#contract-feerouter) |
| `CctpSweepReceiver` | Stateless CCTP V2 bridge adapter: receives a sweep, makes one `FeeRouter` deposit, and logs each operator's part with `SweepReceived` | [016](../adr/016-contract-interactions.md#bridge-adapters) |
| `PaymentPool` | Payment-chain USDC pool with off-chain vouchers and on-chain redemption; pays `operatorBps` at redemption and sweeps the rest over CCTP, up to 32 operators per transfer. Built on the bridge-neutral `PaymentPoolBase` | [003](../adr/003-payments.md) |
| `OriginAssignment` | Namespace origin sets: a vetted publisher seats and unseats registered nodes as origins for its namespaces | [011](../adr/011-content-takedown.md) |
| `ManualVettingPolicy` | Genesis vetting policy: a `VETTER_ROLE` holder approves which publishers may seat origins | [011](../adr/011-content-takedown.md#vetting-policies) |
| `OpenVettingPolicy` | Vetting policy that vets every publisher; for local and test deployments only | [011](../adr/011-content-takedown.md#vetting-policies) |
| `ContentBlacklist` | Regional notice lists of one-way deny tags, each written only by the body the foundation registers for that region, plus an append-only mutation ledger nodes follow | [011](../adr/011-content-takedown.md) |
| `PublisherRegistry` | Permissionless namespace creation and two-step namespace ownership transfer | [002](../adr/002-content-addressing.md) |
| `DecdnGovernor` | Capacity-weighted on-chain governor with a Timelock executor; sensitive proposals need two thirds of votes cast, a 20% quorum and a 7-day delay | [036](../adr/036-capacity-voting-weight.md), [009](../adr/009-governance.md) |
| `Ed25519Verifier` | RFC 8032 PureEdDSA verifier (crypto-lib EIP-6565) with strict canonicalization guards | — |

Library:

- `DeclaredMbpsHistoryLib` — per-operator paid-capacity history for
  `OperatorRegistry`, keyed by epoch and read back as the ADR 036 vote weight.

## Layout

```
contracts/
  src/            — contracts (PaymentPoolBase abstract) + 1 library
    interfaces/   — frozen external surfaces (I*.sol), including the CCTP V2 calls
  test/           — Foundry suite (*.t.sol + mocks/ + ed25519-vectors/)
  testnet/        — LoopbackCctp (same-chain CCTP for local deploys)
  script/         — DeployProtocol (governance chain), DeployPaymentPool (each
                    payment chain), BaseProtocolDeploy,
                    TransitionToGovernor, DistributeToken (one-time operator budgets)
  lib/            — submodules: openzeppelin-contracts, forge-std, crypto-lib
```

`TransitionToGovernor` broadcasts nothing. It prints the Timelock calldata for a
governance action to schedule, so it cannot transition anything itself. It ends the [ADR 009](../adr/009-governance.md#bootstrap-multisig-phase)
bootstrap-multisig phase. The deploy enters that phase when it sets `BOOTSTRAP_MULTISIG`,
which `DeployProtocol` requires on Ethereum mainnet and leaves optional on testnets:

```bash
GOVERNANCE_TIMELOCK=<timelock> DECDN_GOVERNOR=<governor> BOOTSTRAP_MULTISIG=<multisig> \
  CANCELLER_MULTISIG=<canceller> \
  forge script script/TransitionToGovernor.s.sol:TransitionToGovernor --rpc-url "$RPC_URL"
```

It reverts `NotInBootstrapPhase` rather than print a batch if the chain is not
mid-bootstrap. The batch also grants the Timelock's `CANCELLER_ROLE` to the canceller
multisig, which can cancel a queued operation and cannot propose or execute. Executing the
batch is **one-way**: it strips the bootstrap multisig's `PROPOSER_ROLE`, so it can never
schedule again, including its own reinstatement. Only the inheriting DAO could restore it,
by vote.

Compiled with solc `0.8.28`, EVM `cancun`, optimizer at 200 runs. CI pins Foundry to `v1.10.1`.

## Build & test

Run from `contracts/`:

```bash
forge fmt --check                       # formatting check (CI gate)
forge build --sizes --deny warnings     # build + report sizes; fail on warnings (CI gate)
forge test                              # default profile: 256 fuzz, 32-depth invariants
FOUNDRY_PROFILE=ci forge test           # 1024 fuzz, 256/50-depth (matches CI)
FOUNDRY_PROFILE=fuzz forge test         # 10k fuzz, 1024/100-depth (nightly/manual)
forge snapshot --diff .gas-snapshot     # current gas vs committed baseline
```

For a local chain with the full suite deployed in one command, run [`./dev-deploy.sh`](dev-deploy.sh). See [`../CONTRIBUTING.md#solidity-development`](../CONTRIBUTING.md#solidity-development) for the full workflow (coverage, gas-snapshot updates, install pins) and the [local-deployment guide](../CONTRIBUTING.md#local-deployment-anvil) for what that script does step by step. `--deny warnings` under `FOUNDRY_PROFILE=ci` is stricter than local `forge test` — the common traps are listed under "CI gotchas" in [`../CONTRIBUTING.md#solidity-development`](../CONTRIBUTING.md#solidity-development).

## Static analysis

| Tool | Gate | Config |
|------|------|--------|
| Slither | fail on medium+ | `slither.config.json` |
| Solhint | lints `src/` + `testnet/` + `script/` (tests excluded) | `.solhint.json` |

`.gas-snapshot` is a committed baseline; regenerate it in the same PR when a change legitimately moves gas. See CONTRIBUTING for how to interpret and suppress findings.

## Dependencies

Git submodules under `lib/`:

- **openzeppelin-contracts** (v5.1.0) — AccessControl, ERC20, Governor, Timelock, SafeERC20.
- **forge-std** — Foundry test/script standard library.
- **crypto-lib** — Smoo.th Ed25519 (EIP-6565) and SHA-512 primitives backing `Ed25519Verifier`.
