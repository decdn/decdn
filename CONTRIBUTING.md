# Contributing to deCDN

## Development Environment

deCDN builds with a native toolchain and works with any editor. Install the prerequisites below, then clone and build.

### Prerequisites

| Tool | Why | Install |
|---|---|---|
| [rustup](https://rustup.rs) | `rust-toolchain.toml` pins Rust `1.100.1` with `rustfmt` and `clippy`; a rustup-managed `cargo` installs and selects that pin on first invocation | `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \| sh` |
| `cargo-nextest` | the test runner this repo and CI use instead of `cargo test` | `cargo install --locked cargo-nextest` |
| `cargo-deny` | license + advisory audit; both a pre-commit hook and a CI check; findings warn and never block, but a run that checked nothing fails | `cargo install --locked cargo-deny` |
| [pre-commit](https://pre-commit.com/) | runs the commit- and push-stage hooks | `pipx install pre-commit` |
| [Foundry](https://book.getfoundry.sh) (`forge`, `anvil`) | contract build/test/fmt hooks and the Anvil e2e journeys; CI pins `v1.10.1` | `curl -L https://foundry.paradigm.xyz \| bash` then `foundryup -i v1.10.1` |
| A C compiler (`cc`) + `make` | `aws-lc-sys` compiles C sources during `cargo build`, and rustc needs `cc` to link; `make` also drives the `adr-book-list` and `adr-ref-hygiene` hooks via `make -C adr` | system package manager (`build-essential` on Debian/Ubuntu); `cmake` is optional but lets `aws-lc-sys` skip its slower cc-only fallback |
| [`gh`](https://cli.github.com/) | issue and PR workflow | system package manager |

Pre-commit covers Solidity too: `forge fmt` and `solhint` run on every commit that touches `contracts/` (solhint needs no local install — pre-commit builds its own node sandbox), `forge build` and `forge test` run on push. The `slither` static-analysis hook is manual-stage and needs its own install — see [Solidity development](#solidity-development).

Two more tools are optional: `jq`, for the [Anvil deployment](#local-deployment-anvil) commands, and Node.js with `npm`, only if you run solhint outside pre-commit (`npm ci` in `contracts/`). The [SDK contract runs](#sdk-contract-runs) need Node.js 20.19+ and pnpm for the TypeScript SDK, and `uv` for the Python SDK. The `decdn dashboard` page (`crates/cli/dashboard/`) needs Node.js 24 and pnpm 10 (`corepack enable` provides it). Without them `cargo build` still succeeds and the `decdn` binary embeds a page that says how to build the dashboard:

```bash
pnpm -C crates/cli/dashboard install --frozen-lockfile
pnpm -C crates/cli/dashboard build   # then cargo build -p decdn-cli embeds it
```

### Clone and Build

```bash
git clone --recurse-submodules git@github.com:decdn/decdn.git
cd decdn
pre-commit install --hook-type pre-commit --hook-type pre-push
cargo build
```

`--recurse-submodules` matters: `contracts/lib/` is two git submodules (forge-std, openzeppelin-contracts), and every `forge` command fails without them. An existing clone catches up with `git submodule update --init --recursive`.

Both hook types matter too: `.pre-commit-config.yaml` sets no `default_install_hook_types`, so a bare `pre-commit install` wires the commit stage only and the `forge build` / `forge test` push gates never fire.

The first build downloads the pinned toolchain and compiles the full dependency graph, so expect a few minutes. Later builds are incremental.

### Verify

```bash
rustc --version            # 1.100.1
cargo nextest --version
cargo deny --version
pre-commit --version
forge --version            # 1.10.1
anvil --version            # the e2e journeys need it
```

## Pre-commit Hooks

The repo uses [pre-commit](https://pre-commit.com/) to enforce formatting and linting, and to report supply chain findings, before each commit.

```bash
pre-commit install --hook-type pre-commit --hook-type pre-push   # one-time setup
pre-commit run --all-files        # run all hooks manually
```

Hooks: trailing-whitespace, end-of-file-fixer, check-yaml, check-merge-conflict, check-added-large-files, markdownlint, `cargo fmt`, `cargo clippy`, `cargo doc`, `cargo deny`, adr-book-list, adr-ref-hygiene, package-embeds, dashboard-lint, deployment-manifest-mirror, toolchain-pin, workflow-hardening, workspace-manifests, binstall-metadata, tracing-field-names, doc-links, crate-edges, forge-fmt, solhint, forge-build, forge-test, slither.

dashboard-lint runs the dashboard's `eslint` and `prettier` when a file under `crates/cli/dashboard/` changes, with pnpm from `PATH`, else through `corepack`. Without the app's `node_modules` it skips and says so, so `pre-commit run --all-files` needs no Node; CI's `dashboard` job lints every change to the app.

The repo-shape hooks (package-embeds, toolchain-pin, workspace-manifests, crate-edges) are stdlib-Python guards under `.github/scripts/`, each with a thin `.sh` wrapper and a pytest suite under `.github/scripts/tests/`; deployment-manifest-mirror is plain bash. They mirror the `packaging` CI job, which is authoritative. The pytest suites run in the `CI tooling tests` job, which is not part of the `CI success` gate, so a failing guard test does not block a merge — the guards themselves do. A new guard follows the same shape: a `check(...)` function the tests can drive on a fixture, a module docstring saying what breaks silently without it, a `repo: local` hook with a scoped `files:` regex, and a named step in `packaging`.

## Issues and Pull Requests

### Issues

Blank issues are off; pick the form that fits:

| Form | Use it for |
|------|-----------|
| Bug report | Behavior that differs from the docs and that you can reproduce with a command |
| Testnet observation | Something you saw on the Arbitrum Sepolia fleet and could not reproduce on demand: nodes, hash, time window, logs |
| Feature request | A new capability or a change to current behavior |
| Design decision or ADR gap | A decision no ADR records, or an ADR that disagrees with another ADR, the code, a contract or a downstream doc |
| Task or chore | Cleanup, test, CI, dependency, toolchain or release work |

Questions go to [Discussions](https://github.com/decdn/decdn/discussions). Vulnerabilities go to `security@decdn.org`, never to a public issue ([SECURITY.md](SECURITY.md)). Deployment problems with the Ansible collection, Helm chart or Compose files belong in [decdn/devops](https://github.com/decdn/devops/issues).

### Labels

Each form sets the issue type (Bug, Feature, Task) and a `kind:` label; a maintainer adds the rest. Labels come in five families, one color each:

| Family | Answers | Values |
|--------|---------|--------|
| `kind:` | what it is | bug, feature, docs, security, chore, test, question |
| `area:` | where it lives | node, cli, client, cache, payments, contracts, protocol, ci |
| `prio:` | when it gets done | critical, high, medium, low |
| `status:` | why it is not moving | blocked, backlog, mainnet-blocking |
| `design:` | the ADR process | adr, missing-decision, consistency, economics |

`good first issue`, `help wanted`, the closure reasons and the Dependabot labels (`dependencies`, `rust`, `github_actions`, `docker`) stay flat: GitHub and Dependabot key on those exact names. `rust` is a Dependabot label, not an area.

The live set on GitHub is the source; there is no label file to keep in sync. Add one with `gh label create NAME --color HEX --description "…"`, using the family's color. Rename with `gh label edit OLD --name NEW`, which keeps the label on every issue and PR that carries it. Delete only after moving open issues off it: a deleted label leaves closed issues without it. An issue form's `labels:` line must name a label that exists, or GitHub drops it silently.

### Pull requests

- Branch from `main`; one concern per PR. A PR on a feature branch runs no CI, so stack on `main` only.
- The PR title is a [Conventional Commit](https://www.conventionalcommits.org/) and becomes the squash-merge subject: `type(scope): subject`, with a type from `feat`, `fix`, `docs`, `chore`, `refactor`, `perf`, `test`, `build`, `ci`, `revert`, a lowercase first letter in the subject, and `!` after the type or a `BREAKING CHANGE:` footer when something breaks. The `pr-title` job gates merge and does not re-run on a title edit; push, or re-run the job.
- Write `Closes #N` once per issue. GitHub reads only the first issue after a single keyword.
- `CHANGELOG.md` is generated, never edited: `cargo release` renders the whole Conventional Commit history with git-cliff ([RELEASING.md](RELEASING.md)), so the PR title is the changelog line and the release-notes line. A `!` after the type, or a `BREAKING CHANGE:` footer, files it under `### Breaking`.
- The [PR template](.github/pull_request_template.md) carries the verification list: the always-run commands, and the extra gates when a PR touches contracts, a public API snapshot, `adr/`, a crate edge or a metric name.

## Build and Test

```bash
cargo build && cargo clippy          # build + lint
cargo nextest run                    # test (preferred over cargo test)
cargo nextest run -p decdn-protocol   # single crate
cargo fmt -- --check                 # check formatting
cargo deny check                     # license + advisory audit (deny.toml)
```

The pre-commit hook lints only the default-feature workspace. CI's `clippy` job additionally runs
the configurations that unification hides, and they fail independently of the hook:

```bash
CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --all-targets --all-features  # feature-gated targets
CARGO_BUILD_WARNINGS=deny cargo clippy -p decdn-incentive --no-default-features  # redb not linked
CARGO_BUILD_WARNINGS=deny cargo clippy -p decdn-incentive --no-default-features \
  --features buyer-store-core                                                    # the node's config
```

The `--all-features` run is the only one that reaches anything behind an off-by-default feature —
the `anvil-e2e` targets (journeys and the two `decdn-node` anvil tests), the `anvil-e2e` +
`sdk-e2e` `gateway_sdk` and `gateway_sdk_python` targets, and `public-api-test`. Run it before
pushing a change that touches gated code, or the first thing that tells you is a red CI.

### Compiler cache

[kache](https://github.com/kunobi-ninja/kache) caches compiler output by content, so a new
worktree or a fresh `target/` restores most crates instead of compiling them. It is optional and
set per machine; the repository config does not name it. Measured on 16 cores, a full
`cargo build --workspace --all-targets` in a new worktree takes 54s with a warm cache, against
204s without one.

```bash
cargo install --locked kache
```

Then add the wrapper to `~/.cargo/config.toml`:

```toml
[build]
rustc-wrapper = "kache"
```

And turn on adaptive incremental compilation in `~/.config/kache/config.toml`:

```toml
[cache]
adaptive_incremental = true
```

The second setting is required. By default kache turns incremental compilation off, and a rebuild
after a one-line `decdn-protocol` edit then takes 125s instead of 44s. `kache init` also edits
your shell profile and installs a test runner; the setup above uses only the wrapper.
`kache stats` shows the hit rate, and `kache explain` names why the last build missed.

A library crate that reads a path with `env!` (for example `CARGO_MANIFEST_DIR`) embeds the
checkout path. It misses the cache in each new worktree, and so does every crate that links it.
Read such a value at run time with `std::env::var_os`; cargo and nextest set `CARGO_MANIFEST_DIR`
for every test process.

### Unit test placement

Every unit-test module lives in its own file. Declare it in the source file and put the body in a
child file — `foo/tests.rs` for `foo.rs`, or `tests.rs` beside a `lib.rs`, `main.rs` or `mod.rs`:

```rust
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
```

The rule has no size threshold, and it covers every module gated on test code only:
`#[cfg(test)]`, `#[cfg(all(test, …))]`, `#[cfg(feature = "test-support")]` and
`#[cfg(any(test, feature = "test-support"))]`, whatever its name (`tests`, `prop_tests`,
`test_support`, …). `test-support` is the workspace's name for a test-only feature; the same
test fails if a crate turns it on by default or through a normal dependency. The tests stay child modules,
so they keep access to private items. Do not move them to `crates/*/tests/`: an integration test
reaches only `pub` items. `crates/e2e/tests/no_inline_test_modules.rs` parses every source file
under `crates/` and fails on any test module with an inline body. It runs in the default
`cargo nextest run`.

CodeQL skips these files by name (`.github/codeql/codeql-config.yml`): `tests.rs`, `*_tests.rs`,
`proptests.rs`, `test_support.rs` and `tests_support.rs` under `src/`. Name a new test module to
match, or its fixture secrets raise alerts. The same test fails if a file with one of those names
is not a test module, so a production file never drops out of the analysis.

### Public API snapshot

`decdn-protocol`, `decdn-client` and `decdn-seal` each carry a [`public_api`](https://crates.io/crates/public_api) +
[`insta`](https://crates.io/crates/insta) snapshot test that guards the exported surface
against unintended changes: the wire types and ALPN definitions ([issue #304]), the
client SDK ([issue #1150]), and the sealed-blob library with its `grant` feature. Each is
feature-gated and **not** part of `cargo nextest run --workspace`. The dedicated `public-api`
CI job runs it and **blocks the PR** on any diff.

```bash
# Run (and update) the snapshot. Required when you intentionally change the public API:
INSTA_UPDATE=always cargo nextest run -p decdn-protocol --features public-api-test
INSTA_UPDATE=always cargo nextest run -p decdn-client --features public-api-test
INSTA_UPDATE=always cargo nextest run -p decdn-seal --features public-api-test
# or, to review interactively:
cargo insta review
```

- The `.snap` diff **must land in the same PR** as the API change — that's the whole point.
- **No nightly needed.** `public-api` parses rustdoc JSON (nominally nightly-only); the test
  emits it with the pinned **stable** toolchain via `RUSTC_BOOTSTRAP=1`, so it's deterministic
  and runs anywhere the workspace already builds. The one coupling: a deliberate toolchain
  bump can change rustdoc's JSON `format_version`, which may require bumping `public-api` and
  regenerating the `.snap` in the same PR (see the header comment in
  `crates/protocol/tests/public_api.rs`).

[issue #304]: https://github.com/decdn/decdn/issues/304
[issue #1150]: https://github.com/decdn/decdn/issues/1150

### SDK contract runs

Two SDKs run their contract suites here against the real binary. Each SDK's
fake gateway mirrors this gateway's HTTP contract
([appendix-gateway](adr/appendix-gateway.md)). The runs are in the
`SDK contract` workflow (`.github/workflows/sdk-contract.yml`, pull requests
only), each at the commit its own pin names:

- The TypeScript SDK, `@decdn/client` before 0.4 on npm, is
  [decdn/sdk-typescript](https://github.com/decdn/sdk-typescript). The pin is
  `.github/sdk-typescript.sha`.
- The Python SDK, `decdn` 0.1 on PyPI, is
  [decdn/sdk-python](https://github.com/decdn/sdk-python). The pin is
  `.github/sdk-python.sha`.

Both runs need `anvil` and `forge` on `PATH` (as for the journeys) and built
binaries:

```bash
cargo build -p decdn-cli -p decdn-node
```

TypeScript:

```bash
git clone https://github.com/decdn/sdk-typescript ../sdk-typescript
git -C ../sdk-typescript checkout "$(cat .github/sdk-typescript.sha)"
pnpm -C ../sdk-typescript install --frozen-lockfile --ignore-scripts
DECDN_SDK_DIR="$PWD/../sdk-typescript" \
  cargo nextest run -p decdn-e2e --features anvil-e2e,sdk-e2e --test gateway_sdk
```

`--ignore-scripts` matches CI: the run needs no install scripts.

Python:

```bash
git clone https://github.com/decdn/sdk-python ../sdk-python
git -C ../sdk-python checkout "$(cat .github/sdk-python.sha)"
(cd ../sdk-python && uv sync --frozen)
DECDN_SDK_PYTHON_DIR="$PWD/../sdk-python" \
  cargo nextest run -p decdn-e2e --features anvil-e2e,sdk-e2e --test gateway_sdk_python
```

`DECDN_SDK_DIR`
keeps its name for the TypeScript run because released SDK scripts read it.
Each target has the `sdk-e2e` feature, so the `anvil-e2e` journeys never build
them. A run fails, rather than skips, without `DECDN_SDK_DIR`, `node` or the
SDK's `node_modules` (TypeScript) or without `DECDN_SDK_PYTHON_DIR`, `uv` or
the SDK's `.venv` (Python). It also fails on a skipped or todo contract test,
and when the suite did not reach this gateway.

A gateway change an SDK can observe goes in this order: its SDK PR that
updates the fake gateway and contract suite lands first, then the decdn PR
moves that SDK's pin to it in the same change as the gateway. A new SDK
commit runs here only when a decdn PR moves its pin.

## Solidity development

Contracts live in `contracts/` and use [Foundry](https://book.getfoundry.sh). CI pins Foundry to `v1.10.1`; install a matching local toolchain via [`foundryup`](https://book.getfoundry.sh/getting-started/installation).

**Common commands (run from `contracts/`):**

```bash
forge fmt --check                       # formatting check (CI gate)
forge build --sizes --deny warnings     # build + report sizes; fail on warnings (CI gate)
forge test                              # default profile: 256 fuzz, 32-depth invariants
FOUNDRY_PROFILE=ci forge test           # 1024 fuzz, 256/50-depth (matches CI)
FOUNDRY_PROFILE=fuzz forge test         # 10k fuzz, 1024/100-depth (nightly/manual)
FOUNDRY_PROFILE=fork forge test         # test/fork/ only: deployed contracts on public RPCs (manual, needs the network)
FOUNDRY_PROFILE=coverage forge coverage --report lcov --no-match-coverage 'test/'
FOUNDRY_PROFILE=ci forge snapshot --diff .gas-snapshot   # current gas vs committed baseline
```

**Local static analysis:**

```bash
# Solhint (lint) — uses contracts/package.json + package-lock.json
cd contracts && npm ci && npm run lint

# Slither (SAST) — requires `pip install slither-analyzer`
cd contracts && slither . --config-file slither.config.json
```

The pre-commit hooks run `forge-fmt` and `solhint` on every commit; `forge-build` and `forge-test` on `git push`; `slither` is manual-stage (`pre-commit run --hook-stage manual slither`).

**Updating the gas snapshot baseline:**

The `.gas-snapshot` baseline is an **enforced gate**, not advisory. The `solidity build+test` CI
job (path-filtered to `contracts/**`) regenerates the snapshot under `FOUNDRY_PROFILE=ci` and
**fails the build if the deterministic entries differ** from the committed file. So when a
contract change moves gas, regenerate the committed snapshot in the **same PR**:

```bash
cd contracts && FOUNDRY_PROFILE=ci forge snapshot --force --snap .gas-snapshot
git add .gas-snapshot
```

Use the pinned Foundry version, and keep `--force`: `via_ir` output varies with the set of files
one compiler run takes, so an incremental build gives different gas for some tests. CI builds the
whole tree for the same reason.

The gate compares only the deterministic (non-fuzz) entries — lines containing `runs:`
(fuzz mean/median, invariant call counts) are stripped before the diff. Foundry's fuzz μ/~ gas
is not reproducible across machines, so those lines drift freely (and a fresh `forge snapshot`
will rewrite them); only the ~620 non-fuzz entries are byte-stable at the pinned forge + solc
version and are what the gate enforces. A sticky PR comment shows the deterministic diff on both
pass (empty) and fail (the drifted entries).

**Interpreting CI findings:**

- **Slither** fails CI on medium-and-above findings (`fail_on: medium` in `slither.config.json`, also passed as `fail-on: medium` to `crytic/slither-action`); detailed output lives in the job log. SARIF upload to code-scanning is **commented out** in `ci.yml` because the repo does not have GitHub Advanced Security enabled; re-enable the step (and the matching `security-events: write` + `actions: read` permissions) when GHAS is turned on or the repo flips public. For true positives, fix the contract. For confirmed false positives, suppress *inline* (`// slither-disable-next-line <detector>` with a comment justifying the suppression) — never expand `detectors_to_exclude` in `slither.config.json`. Detectors currently excluded globally: `naming-convention` (overlaps with solhint's name-mixedcase rules), `solc-version` and `pragma` (satisfied by the explicit `solc_version` pin in `foundry.toml`).
- **Solhint** failures point at code; fix the code rather than disabling the rule. Rule changes require a separate PR with rationale. Solhint lints `contracts/src/`, `contracts/testnet/`, and `contracts/script/` (per the `lint` script in `contracts/package.json`); test files (Foundry's `test_xxx_yyy` convention) are out of scope by design.
- **Coverage** goes to GitHub Code Quality, which posts the PR coverage comment and per-file deltas against `main`. The `solidity-coverage` job converts forge's LCOV with `.github/scripts/lcov_to_cobertura.py`, because Code Quality reads Cobertura XML only; the `test` job uploads the Rust report that `cargo llvm-cov --cobertura` writes. Both uploads are best-effort and need Code Quality enabled in the repository settings.

**CI gotchas (subtler than local `forge test`):**

CI (`.github/workflows/ci.yml`) runs Solidity jobs that fail on warnings local `forge test` ignores. Reproduce them locally by running the `FOUNDRY_PROFILE=ci` commands above before pushing.

- **`--deny warnings` is fatal under `FOUNDRY_PROFILE=ci`.** It covers both solc warnings AND forge-lint warnings. The most common solc trap is **W5740 (unreachable code) in OZ `ReentrancyGuard._nonReentrantAfter`** when a `nonReentrant` function body always reverts. Either drop `nonReentrant` on always-reverting stubs, or route the call through a TRULY-abstract function (no body) so solc can't propagate the revert. Virtual hooks with concrete bodies are NOT enough — solc inlines them at compile time.
- **Forge-lint warnings** (`unsafe-typecast`, `erc20-unchecked-transfer`) are suppressed globally in `contracts/foundry.toml` `[lint] exclude_lints = [...]` because per-line waivers would be ~60 sites. The `bytes32("literal")` event-key casts and test-only ERC20 transfers are safe by construction.
- **`PaymentPool` compiles through `via_ir`, the rest of the tree does not** (`compilation_restrictions` in `contracts/foundry.toml`). Every file that imports `PaymentPool.sol` compiles the same way. Two things follow. A contract imported by both kinds of file gets two artifacts (`X.default.json`, `X.via-ir.json`) and no `X.json`, so a test that imports `PaymentPool` and needs a contract the Rust fixtures load by path deploys it with `deployCode`. And `via_ir` may reuse a `block.timestamp` read across `vm.warp`, so such a test reads the time once, before the warp. To verify the deployed source, pass `--compilation-profile via-ir` to `forge verify-contract`.
- **Slither directive placement matters.** `// slither-disable-next-line <detector>` must be the **immediate predecessor** of the target line — comments in between break the targeting. For `unused-return` on tuple destructuring, slither attributes the finding to the **enclosing function**, so the directive goes above the `function` declaration, not the call site.
- **`forge fmt` vs `solhint` 120-char rule** can disagree by ±1 char on named-args revert calls. Positional args (`revert ParamOutOfBounds(value, floor, ceiling)`) are the safe tie-breaker.
- **`emit` before `revert`** in always-reverting functions lets solc classify them as state-mutating (avoids the "function state mutability can be restricted to view" warning, which is also fatal under `--deny warnings`).
- **Pre-commit hooks** re-run forge-fmt and solhint. If a hook auto-fixes, the commit aborts and you re-stage; CI's `forge fmt --check` then passes.

### Local deployment (Anvil)

`script/DeployProtocol.s.sol` deploys the governance-chain suite (including `FeeRouter`), hands all governance roles to the `TimelockController`, and writes a `deployments/<chainId>.json` manifest. `script/DeployPaymentPool.s.sol` deploys one `PaymentPool` on a payment chain and writes `deployments/<chainId>-payment.json`. Neither script deploys USDC or CCTP — they wrap existing contracts — so a local deploy first stands up the `MintableUSDC` mock from `test/mocks/` and the local-only `LoopbackCctp` from `testnet/`, which plays CCTP V2 on both sides of one chain. Circle's CCTP refuses a burn to its own chain, so a one-chain deployment works only with the loopback.

**One-command setup:** from `contracts/`, run [`./dev-deploy.sh`](contracts/dev-deploy.sh). It boots Anvil, deploys the USDC mock, the loopback CCTP, the governance suite, a payment pool and a TOKEN budget for three operator accounts, prints the deployed addresses, and stays in the foreground (Ctrl-C tears it all down). The manual steps below show what it does end to end.

Run everything from `contracts/`. The addresses/keys below are Anvil's deterministic defaults (accounts #0–#2); never use them anywhere but a local chain.

```bash
# 1. Start a local chain (chain id 31337). Leave running in another terminal.
anvil

# 2. Deploy the USDC mock and capture its address.
USDC=$(forge create test/mocks/MintableUSDC.sol:MintableUSDC \
  --rpc-url http://127.0.0.1:8545 \
  --private-key 0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80 \
  --broadcast --json | jq -r .deployedTo)

# 3. Deploy the loopback CCTP (domain 0). Local only: it checks no attestation.
CCTP=$(forge create testnet/LoopbackCctp.sol:LoopbackCctp \
  --rpc-url http://127.0.0.1:8545 \
  --private-key 0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80 \
  --broadcast --json --constructor-args 0 | jq -r .deployedTo)

# 4. Deploy the governance suite. The addresses are required; for local testing any EOA
#    works. EMERGENCY_MULTISIG is account #1; INITIAL_TOKEN_HOLDER is the
#    deployer (account #0, the `--sender`) so it holds the genesis TOKEN and can
#    later send operator budgets. LAUNCH_K is the burn share per Mbps per epoch
#    (18 decimals; 1e9 burns 1 TOKEN per Mbps per epoch at 1B supply). FEE_RECIPIENT
#    is the address FeeRouter forwards the fees to — required, and never the
#    Timelock the script deploys; the deployer receives the fees locally.
#    INITIAL_VETTER is the genesis VETTER_ROLE holder on ManualVettingPolicy —
#    required, because a deploy with no vetter can vet no publisher;
#    the deployer plays it locally. FOUNDATION is the FOUNDATION_ROLE holder
#    (the legal representative's multisig in production); the deployer plays it
#    locally and keeps the role after the handoff. The
#    deployer must NOT be forge's default sender, so always pass `--sender`
#    explicitly. CURRENT_TERMS_HASH is any non-zero bytes32 for local testing —
#    OperatorRegistry rejects the zero sentinel, so an accidental terms-disabled
#    deployment is forbidden.
LAUNCH_K=1000000000 \
FEE_RECIPIENT=0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266 \
USDC_ADDRESS=$USDC \
EMERGENCY_MULTISIG=0x70997970C51812dc3A010C7d01b50e0d17dc79C8 \
INITIAL_TOKEN_HOLDER=0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266 \
INITIAL_VETTER=0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266 \
FOUNDATION=0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266 \
CURRENT_TERMS_HASH=0x0000000000000000000000000000000000000000000000000000000000000001 \
forge script script/DeployProtocol.s.sol:DeployProtocol \
  --rpc-url http://127.0.0.1:8545 \
  --sender 0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266 \
  --private-key 0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80 \
  --broadcast

# 5. Deploy the payment pool, sweeping to the FeeRouter step 4 deployed.
#    GOV_MANIFEST makes the script check SWEEP_RECIPIENT and the governance
#    chain against that manifest.
USDC_ADDRESS=$USDC \
CCTP_TOKEN_MESSENGER=$CCTP \
SWEEP_RECIPIENT=$(jq -r .contracts.FeeRouter deployments/31337.json) \
GOV_MANIFEST=deployments/31337.json \
PAUSER=0x70997970C51812dc3A010C7d01b50e0d17dc79C8 \
forge script script/DeployPaymentPool.s.sol:DeployPaymentPool \
  --rpc-url http://127.0.0.1:8545 \
  --sender 0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266 \
  --private-key 0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80 \
  --broadcast

# 6. Read back the deployed addresses.
jq . deployments/31337.json deployments/31337-payment.json
```

Notes and common snags:

- **A testnet deployment uses two chains and Circle's own CCTP.** Governance goes on Ethereum Sepolia (chain id 11155111, CCTP domain 0) and the pool on Arbitrum Sepolia (421614). Run `DeployProtocol` against Ethereum Sepolia first. Then run `DeployPaymentPool` against Arbitrum Sepolia with `GOV_MANIFEST=deployments/11155111.json`, `SWEEP_RECIPIENT` set to the `FeeRouter` in that manifest, `SWEEP_DOMAIN=0` (the default), and Arbitrum Sepolia's own `USDC_ADDRESS` and `CCTP_TOKEN_MESSENGER`. Always set `GOV_MANIFEST`: USDC that a sweep sends to a wrong recipient or a wrong chain is lost, and the pool cannot be changed. With it, the script checks `SWEEP_RECIPIENT` against the manifest's `FeeRouter` and refuses a manifest from the wrong network: a production payment chain takes only the Ethereum mainnet manifest (`chainId` 1), and a test chain takes any other. For a suite on Ethereum or Ethereum Sepolia it also requires `SWEEP_DOMAIN=0`. Every chain that the script does not list as a test chain is a production chain. With or without a manifest, the script reads the payment chain's own CCTP domain from `CCTP_TOKEN_MESSENGER` and refuses it as `SWEEP_DOMAIN`, because CCTP refuses a burn to its own chain; a messenger that names no domain, such as `LoopbackCctp`, deploys only on a local anvil chain. Without `GOV_MANIFEST`, a test-chain deploy only logs a warning that names the unchecked recipient and domain, and a production deploy reverts.
- **`MIN_SWEEP` is immutable.** It is the smallest fee total `sweep()` sends, in USDC base units (default 25000000, 25 USDC). The contract rejects zero, and the deploy script rejects a value above 1,000 USDC. Set a lower value on a testnet with little traffic.
- **Drop `--broadcast` for a dry run** — the script simulates against the fork and prints addresses without sending transactions.
- **Required env vars:** `DeployProtocol` needs `USDC_ADDRESS`, `EMERGENCY_MULTISIG`, `INITIAL_TOKEN_HOLDER`, `INITIAL_VETTER`, `FOUNDATION`, `CURRENT_TERMS_HASH`, `LAUNCH_K`, `FEE_RECIPIENT` (never the Timelock), and takes `BETA_TOKEN`; `DeployPaymentPool` needs `USDC_ADDRESS`, `CCTP_TOKEN_MESSENGER`, `SWEEP_RECIPIENT`, `PAUSER`, and takes `OPERATOR_BPS` (default 9000), `DISPUTE_WINDOW`, `MIN_DEPOSIT`, `MIN_SWEEP`, `SWEEP_DOMAIN` with reference defaults, and `GOV_MANIFEST`. Every other governance-chain parameter (`TIMELOCK_DELAY`, …) has a production-shaped default and is overridable via env var — see `_readConfig` in `DeployProtocol.s.sol` for the full list and defaults.
- **`--sender` becomes the deployer.** The script reverts (`DeployerIsForgeDefaultSender`) if you let forge use its default sender, so always pass `--sender`. The deployer's roles are granted to the Timelock and then revoked as the final step; the script reverts if any privileged role is left on the deployer.
- **Re-running on the same chain reverts** with `ManifestAlreadyExists` (the guard fires before any gas is spent). Either `rm deployments/31337.json`, restart Anvil for a clean slate, or set `FORCE_OVERWRITE_MANIFEST=true`.
- **The split is set on each payment chain.** `PaymentPool` pays the operator `operatorBps` (9000) at redemption and sweeps the other 10% to `FeeRouter`, whose `forward()` pays its whole balance to the fee recipient. Governance changes the recipient with `FeeRouter.setFeeRecipient`, a sensitive proposal.
- **A real-network deploy is mirrored into the CLI.** `decdn config init --chain <name>` bakes contract addresses read from the manifests of a `KNOWN_CHAINS` entry in `crates/cli/src/known_chains.rs`: the governance manifest `<chainId>.json` and one `<chainId>-payment.json` per payment chain, embedded at compile time from `crates/cli/deployments/`. That directory is a copy, because `include_str!` cannot reach outside the crate and the published `decdn-cli` would otherwise not build; `contracts/deployments/` stays canonical. After a deploy of a target the CLI knows about, `cp` its manifests across and set the scan start blocks in its entry: `l2_start_block` for the governance chain and `start_block` for each payment chain, the earliest contract creation block from the explorer (a manifest's `deployBlock` can be an L1 number on an L2, and `decdn node earnings --address` scans `eth_getLogs` from `start_block`). The `packaging` CI job and the `deployment-manifest-mirror` pre-commit hook fail on drift, so this cannot be forgotten silently. Local chain ids (31337) are not mirrored. `KNOWN_CHAINS` is empty until the next testnet deploy, so `config init` writes a template with every address left to fill in.
- **Operator TOKEN budgets:** `script/DistributeToken.s.sol:DistributeToken` sends each listed operator one budget, a 100 Mbps seat for `EPOCHS` epochs at `K_WAD` plus `BUFFER_BPS` (default 2500), from the `--sender`, which holds the TOKEN. It reads `TOKEN_ADDRESS`, `OPERATORS` (comma-separated), `K_WAD` and `EPOCHS`; `BETA_LIST=true` lists each operator on a `BetaToken` first.

## Rust Toolchain

`rust-toolchain.toml` pins an exact stable release (currently `1.100.1`); CI uses the same pin via the `toolchain: 1.100.1` input of every `dtolnay/rust-toolchain` step (the action itself is pinned by commit SHA) so pre-commit's `cargo clippy` runs the identical lint *rules* as CI. Identical rules, not identical coverage: the hook runs one invocation over the default-feature workspace, while the `clippy` job runs four (see [Build and Test](#build-and-test)). Under a rustup-managed `cargo`, the pinned toolchain auto-installs and is selected on first `cargo` invocation; other setups need to install `1.100.1` manually.

A toolchain bump touches three kinds of site: `rust-toolchain.toml`, `Cargo.toml`'s `rust-version` and the workflows' `toolchain:` inputs. `.github/scripts/check-toolchain-pin.sh` (the `toolchain-pin` hook and the `packaging` CI job) refuses them to differ, so they move in the same PR. All carry the same `X.Y.Z`; a two-part `rust-version` is refused for that reason, and a `with: toolchain:` input on a `dtolnay/rust-toolchain` step counts as that step's version. `.github/scripts/check-toolchain-pin.sh --set X.Y.Z` moves every site, and each exact mention of the old version in CONTRIBUTING.md and CLAUDE.md, then runs the same check. Run it on a branch for a new stable release, and open the PR by hand.

MSRV (`rust-version.workspace = true` → 1.100.1) is the lower bound the workspace must compile under. It equals the stable lint pin, so there is no separate MSRV job: every Rust job compiles on that toolchain (only the `Semver` workflow's cargo-semver-checks step builds rustdoc JSON on `stable`), and the pin check keeps the two from drifting apart. If MSRV is ever lowered below the pinned toolchain, add a dedicated `cargo check` job on the older floor and relax the pin check to a floor comparison.

The workspace is on `resolver = "3"`, which reads that `rust-version`: it defaults `resolver.incompatible-rust-versions` to `fallback`, so `cargo update` prefers dependency versions whose own declared MSRV is at or below ours instead of silently pulling one that raised it past the pinned toolchain. Resolver 3's feature-unification rules are identical to resolver 2's. If a dependency you need resolves to an older version than expected, that is this fallback at work — raise the workspace MSRV and the toolchain pin together rather than reaching for `--ignore-rust-version`.

## Code Style

**Language:** Rust (edition 2024, MSRV 1.100.1).

`rustfmt.toml` sets `max_width = 100`.

**Anti-panic policy:** Clippy denies `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `todo`, and `unimplemented` workspace-wide. Use `Result`/`Option` combinators or `.get()` for indexing. This is the most common CI failure for new code.

**Numeric safety:** `cast_possible_truncation`, `cast_sign_loss`, and `cast_precision_loss` are `deny`, not `warn`. A narrowing or sign-changing cast needs a per-site `#[allow]`/`#[expect]` with a comment saying why it cannot lose data.

**No stray output:** `print_stdout`, `print_stderr`, and `dbg_macro` are `deny`. The `decdn` CLI is a terminal UI and allows both print lints at its library crate root; everywhere else, use `tracing`. The few production sites that run before the subscriber exists carry a per-site `#[expect]` with a reason — except where the `eprintln!` is itself `cfg`-gated, which takes an `#[allow]` scoped to that block, because an `#[expect]` would go unfulfilled in the build that turns the `cfg` on.

**Say what you mean:** `elided_lifetimes_in_paths` and `unreachable_pub` are `warn`. Write `Foo<'_>` when the type borrows, and give an item inside a private module the visibility it actually has (`pub(crate)` / `pub(super)`) rather than a bare `pub`. Both are machine-fixable — `cargo clippy --fix --workspace --all-targets` applies them.

**`missing_docs` is `warn`:** every public item — including struct fields and enum variants — carries a doc comment. The `alloy::sol!` bindings are the exception: each generated block opts out where it is declared, so a new binding needs the same `#[allow(missing_docs)]` on its wrapper. New docs are link-checked too: the `doc` gate runs `CARGO_BUILD_WARNINGS=deny cargo doc --workspace --no-deps --document-private-items`, so a broken `[`Type`]` link fails the build.

## Working with ADRs

ADRs in `adr/` are the primary deliverables right now. `adr/architecture.md` is the living overview and index of all decisions; numbered files cover individual decisions.

Operator runbook entries go in [docs/runbook.md](docs/runbook.md); cross-reference the alert or metric that surfaces the failure.

**Conventions:**

- File naming: `NNN-topic.md` (zero-padded 3-digit prefix). Check `adr/` for the current highest number to determine the next sequence.
- Write ADR prose in [ASD-STE100 Simplified Technical English](https://en.wikipedia.org/wiki/Simplified_Technical_English): short sentences, active voice, present tense, one idea per sentence, simple approved vocabulary. Keep new ADRs and edits consistent with it.
- When changing any ADR, check for cross-ADR consistency — terms, parameters, and protocol names must match across all ADRs and `architecture.md`. This is the most common source of bugs in this repo.
- `architecture.md` must be updated whenever an ADR changes a user-visible summary point

**Section names.** Recurring sections other than `Context`, `Decision` and `Consequences` use one name each, so the reading-order book filter (`adr/_build/strip-meta-sections.lua`) keys off a stable set:

| `## H2` | Purpose | In the reading-order book? |
| --- | --- | --- |
| **Cross-ADR Impact** | How this ADR relates to or couples with other ADRs | Yes |
| **Deferred & Open** | Deferred work and open questions | No, stripped |
| **Non-Goals** | Scope exclusions | Yes |
| **References** | Bibliography and external links | Yes |

ADRs carry no `Alternatives Considered` section; git history holds rejected designs. The numeric `adrs.pdf` keeps every section.

**Consistency checks when editing ADRs:**

- Grep for renamed terms/parameters across all `adr/*.md` files
- Verify ALPN strings, message type names, and protocol version identifiers match `005-protocol.md`
- Verify token names (TOKEN/USDC), contract references, and fee parameters match `003-payments.md` and `026-tokenomics.md`
- Verify contract interaction flows and function signatures match `016-contract-interactions.md`
- Verify privacy claims and data-flow assertions match `017-privacy.md`
- Confirm `architecture.md` summary still reflects any changed ADR

```bash
# Quick consistency checks
grep -rn 'cdn/[a-z]*/v[0-9]' adr/      # find all ALPN references
grep -rn 'TOKEN\|USDC' adr/             # find all token references
grep -rn 'function\|contract\|modifier' adr/  # find Solidity interface references
```

## Adding a New ALPN Protocol Handler

Each ALPN listed in [ADR 005](adr/005-protocol.md) (`cdn/client/v1`, `cdn/dht/v1`) is served by a struct that implements `iroh::protocol::ProtocolHandler` and is registered on the node's `Router` (`crates/node/src/router.rs`) at runtime startup. [`crates/node/src/handlers/dht.rs`](crates/node/src/handlers/dht.rs) is the canonical reference for a request–response handler — copy its shape when adding a new handler.

The pieces live in two crates, in this order:

1. **`crates/protocol/`** (leaf crate) — ALPN constant, wire message enum, request/response structs.
2. **`crates/node/src/handlers/`** — handler struct + `ProtocolHandler` impl. The `node` crate is the wiring layer: the runtime in `crates/node/src/runtime/mod.rs` selects the concrete handler.

### Step-by-step recipe

#### 1. Declare the ALPN in `crates/protocol/src/lib.rs`

```rust
/// ALPN protocol identifier for <one-line purpose>. See ADR 005.
pub const ALPN_FOO: &[u8] = b"cdn/foo/v1";
```

The `cdn/<name>/v<n>` shape and the version suffix are mandatory. A wire change updates every side in the same release ([ADR 005 § Protocol enums](adr/005-protocol.md#protocol-enums)).

#### 2. Add wire types in a new `crates/protocol/src/<name>.rs` module

Define a top-level enum (e.g. `FooMessage`) wrapping per-direction structs. Variant order is **frozen** — postcard encodes each variant by its declaration index, so reordering is a wire-breaking change. Add a discriminant-locking test like the existing `dht_message_find_value_discriminant_is_zero` in `crates/protocol/src/dht/tests.rs`. The enum goes in the new module:

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FooMessage {
    Request(FooRequest),   // discriminant 0 — locked by test
    Response(FooResponse), // discriminant 1 — locked by test
}
```

The tests go in the module's child file `crates/protocol/src/<name>/tests.rs` (see [Unit test placement](#unit-test-placement)):

```rust
use super::*;

#[test]
fn foo_message_request_discriminant_is_zero() -> Result<(), postcard::Error> {
    let msg = FooMessage::Request(FooRequest { /* ... */ });
    let bytes = postcard::to_allocvec(&msg)?;
    assert_eq!(bytes.first().copied(), Some(0u8));
    Ok(())
}

#[test]
fn foo_message_response_discriminant_is_one() -> Result<(), postcard::Error> {
    let msg = FooMessage::Response(FooResponse { /* ... */ });
    let bytes = postcard::to_allocvec(&msg)?;
    assert_eq!(bytes.first().copied(), Some(1u8));
    Ok(())
}
```

Re-export the new types from `crates/protocol/src/lib.rs` so node-side code can `use decdn_protocol::FooMessage;`.

#### 3. Implement the handler in `crates/node/src/handlers/<name>.rs`

The handler MUST:

- Take an `Arc<ConnectionLimiter>` and call `limiter.acquire(&conn)` first thing inside `serve`. On `Err(reason)`, close the connection with `APP_ERR_RATE_LIMITED` (`0x10`) and return `Ok(())` — rate-limited rejections are normal load-shedding, not protocol faults, and returning `Err` here makes iroh log every rejection (the exact amplification a flooder is trying to cause).
- Hold a `_guard = self.metrics.connection_guard()` for the lifetime of an accepted connection so `decdn_active_connections` is correct.
- If the handler keeps a connection open between streams, call `permit.park(&limiter)` when the connection goes idle and `permit.wake(&limiter)` when its next stream arrives. A parked connection holds an idle slot, not a work slot, so it takes no slot that work needs. On a refused park, keep the work slot only briefly: close the connection soon after the last answer is delivered, as the DHT handler (once the answer is acknowledged) and the client handler (after the unpaid idle) do. On a refused wake, close it with `APP_ERR_RATE_LIMITED` and the reason's `as_str()`.
- Wrap each ordered protocol step in a `tokio::time::timeout`. The DHT handler uses `FIRST_STREAM_TIMEOUT = 5s`, `READ_TIMEOUT = 5s` and `CLOSE_TIMEOUT = 3s`. Without timeouts a single peer can pin a handler task indefinitely by stalling at any step.
- Map frame/decode errors to the [ADR 005 application error codes](adr/005-protocol.md#application-error-codes) — `0x01 UNSUPPORTED_MESSAGE`, `0x02 MESSAGE_TOO_LARGE`, `0x03 MALFORMED_MESSAGE` — and propagate them via `RecvStream::stop` / `SendStream::reset`. For 1:1 connection-stream protocols also call `conn.close(VarInt::from_u32(code), b"...")` so the code reaches the peer deterministically.
- Match every `FrameError` variant explicitly when mapping to app codes — the explicit match makes a future `#[non_exhaustive]` addition fail the build instead of silently collapsing into `MALFORMED_MESSAGE`.
- Increment a metric on success (e.g. `self.metrics.foo_request()`) and emit `tracing::warn!(app_code, error = %e, ...)` on each rejected request.

The shape of the handler:

```rust
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::endpoint::Connection;

pub struct FooHandler { /* fields: node_id, metrics, limiter, ... */ }

impl FooHandler {
    pub const ALPN: &'static [u8] = decdn_protocol::ALPN_FOO;
    pub fn new(/* deps */) -> Self { /* ... */ }

    async fn serve(&self, conn: Connection) -> anyhow::Result<()> {
        // limiter.acquire → metrics guard → accept_bi → read_frame
        // → decode_message → handle → encode_message → write_frame → finish
    }
}

impl ProtocolHandler for FooHandler {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        self.serve(conn)
            .await
            .map_err(|e| AcceptError::from_err(std::io::Error::other(e.to_string())))
    }
}
```

#### 4. Re-export the module in `crates/node/src/handlers/mod.rs`

```rust
pub mod foo;
```

#### 5. Wire it onto the `Router` in `crates/node/src/runtime/mod.rs`

Construct the handler after `ConnectionLimiter` and `Metrics` exist, then add it to the handlers of `Router::spawn` next to `DhtHandler`:

```rust
let foo_handler = Arc::new(FooHandler::new(/* deps */));

Router::spawn(
    ep,
    vec![
        (ClientProtocol::ALPN, Box::new(ClientProtocol::new(client_handler))),
        (DhtHandler::ALPN, Box::new(dht_handler)),
        (FooHandler::ALPN, Box::new(foo_handler)),
    ],
    HandshakeLimits::default(),
    metrics,
)
```

The node's `Router` calls only `ProtocolHandler::accept`. It never calls `on_accepting` or `shutdown`, and at shutdown it drops the `accept` future.

If your handler holds reloadable state (rates, pinned hashes, security limits), follow the existing pattern in `RuntimeReloadState`: store the value behind `Arc<AtomicU64>` / `Arc<RwLock<…>>` and call `reload_state.attach_*` immediately after construction so a SIGHUP delivered during the rest of startup still finds a target.

Bump `SHUTDOWN_DEADLINE` only if your handler's worst-case `accept_bi + read + close` budget exceeds the existing 15-second ceiling.

#### 6. Add a loopback integration test

Mirror [`crates/node/tests/dht_loopback.rs`](crates/node/tests/dht_loopback.rs): build two `iroh::Endpoint`s on `127.0.0.1` with `RelayMode::Disabled`, run your handler on the server endpoint, exercise the full request → response path on the client, and assert metrics increment. Use `permissive_limiter` to bypass rate limits in tests that aren't exercising rate-limit behaviour, and a tightly-configured `ConnectionLimiter` for tests that are.

### Cross-cutting requirements

- **Anti-panic policy** (see [Code Style](#code-style)): no `unwrap`, `expect`, `panic!`, or `arr[i]` indexing. The handler runs on every accepted connection — a panic crashes one task per connection and risks leaking handler state through the `JoinSet`.
- **ADR cross-references in module docs**: every handler module's doc-comment header should name the ALPN it serves and the ADR section that defines its message format and error codes (see the `dht.rs` header for the pattern).
- **Wire shape**: postcard is positional, so the declaration order of fields and enum variants is the wire format. Keep signed fields in the inner signed body and unsigned fields outside it ([ADR 005 § Signed and unsigned fields](adr/005-protocol.md#signed-and-unsigned-fields)). A change to a message shape or an enum order updates every side in the same PR ([ADR 005 § Protocol enums](adr/005-protocol.md#protocol-enums)).
