# CLAUDE.md

## Project Overview

Decentralized CDN (deCDN) — nodes cache and serve content-addressed blobs over iroh QUIC, clients pay per-MB via off-chain USDC shared payment pools. Rust implementation; the initial network deployment targets tens of nodes on an Arbitrum Sepolia testnet. "PoC" in code and ADR comments refers to that network-scale milestone, not contract-surface scope — the on-chain surface ships at full production shape with governance-tunable economics from day one (see [ADR 016 § Contract Inventory](adr/016-contract-interactions.md) and [§ Tunable Economics](adr/016-contract-interactions.md#tunable-economics)).

**Status: Early implementation.** Cargo workspace with 14 crates and two binaries (#421): the `node` crate builds the `decdn-node` daemon (runtime bring-up, admin RPC server, dispatch limiter, the `cdn/client/v1` and `cdn/dht/v1` handlers); the `cli` crate builds the user-facing `decdn` binary (`key-gen`, `whoami`, `config {…}`, `probe`, `gateway`, `get`, `setup`, `node {…}`, `origin {index, bundle}`, `seal {key-gen, derive, open}`, `pool {…}`, `publish {…}`, `self-update`). To pay for its users' downloads, a publisher's backend signs capabilities itself (`docs/sponsor.md`); [decdn/onramp](https://github.com/decdn/onramp) is a reference gate page with installers. See the [Crate Structure](#crate-structure) section for what each crate owns. No crate is a stub. Two SDKs mirror this gateway's HTTP contract in a fake gateway: the TypeScript SDK, `@decdn/client` before 0.4 ([decdn/sdk-typescript](https://github.com/decdn/sdk-typescript)), and the Python SDK, `decdn` 0.1 on PyPI ([decdn/sdk-python](https://github.com/decdn/sdk-python)). Each contract suite runs against the real binary in the pull-request-only `SDK contract` workflow (`.github/workflows/sdk-contract.yml`, job `anvil-e2e-sdk`), at the commit its pin names: `.github/sdk-typescript.sha` or `.github/sdk-python.sha` ([CONTRIBUTING.md § SDK contract runs](CONTRIBUTING.md#sdk-contract-runs)). A gateway change an SDK can observe lands its SDK PR first, then moves that SDK's pin in the same decdn PR as the gateway change.

**Pre-mainnet: wire-breaking changes are fine.** The only deployment is the Arbitrum Sepolia testnet, which is redeployed, never migrated. Do not add backward-compatibility shims, version negotiation, dual-format readers, or migration paths for wire, postcard, ABI, config, or storage changes. Change the format, update every side in the same PR, and delete the old shape. Compatibility work only becomes real after the mainnet deployment.

See [CONTRIBUTING.md](CONTRIBUTING.md) for build commands, ADR conventions, pre-commit hooks, and development environment setup.

**Present-tense canon, never changelog voice.** Docstrings, comments, and ADRs describe current behavior as it is. No "replaced the old X", "used to…", "re-homed from", dates, or "supersedes". Every line must stand alone read cold; history belongs in git, not the source.

**Working specs stay out of the repo.** Write specs to a scratch location while you work; never commit them. Repos store no historical specs.

**ADRs.** ADRs live in `adr/`. They are the primary design artifacts. `adr/architecture.md` is the living overview. See [CONTRIBUTING.md](CONTRIBUTING.md) for ADR conventions.

- The next ADR number is 042. Name each file `NNN-topic.md`. Use a 3-digit prefix.
- List `adr/` and find the highest number before you make a new ADR. Do not trust this note for the current number.
- Do not use these numbers again: 004, 006, 007, 010, 013, 014, 015, 018, 020, 021, 023, 025, 027, 028, 029, 030, 031, 032, 033, 034, 035. Each one is retired or reclassified.
- Delete a retired ADR. Git history keeps it. Do not add the history to this file.
- Write ADRs in ASD-STE100 Simplified Technical English: short sentences, active voice, present tense, one idea per sentence. Every ADR follows this. Keep new ADRs and edits the same.

## Common Commands

```bash
cargo build && cargo clippy          # build + lint (clippy is the usual CI failure)
cargo nextest run                    # test (preferred over cargo test)
cargo nextest run -p decdn-protocol  # single crate
cargo fmt -- --check                 # check formatting
cargo deny check                     # license + advisory audit
pnpm -C crates/cli/dashboard install --frozen-lockfile && pnpm -C crates/cli/dashboard build  # optional: embed the `decdn dashboard` page
pre-commit run --all-files           # run all hooks
# Contracts — mirror what CI runs.
(cd contracts && forge fmt --check && FOUNDRY_PROFILE=ci forge build --sizes --deny warnings && forge test)
(cd contracts && slither . --config-file slither.config.json)  # fail-on: medium
```

Full Solidity workflow, CI gotchas, static analysis, coverage, and gas snapshots live in [CONTRIBUTING.md § Solidity development](CONTRIBUTING.md#solidity-development). CI fails on warnings that local `forge test` ignores, so reproduce with the `FOUNDRY_PROFILE=ci` commands before pushing.

## Architecture

**Language:** Rust (edition 2024, MSRV 1.100.1). **Networking:** iroh (QUIC transport, NAT traversal, content-addressed blobs).

**Code style:** `rustfmt.toml` sets `max_width = 100`.

**Anti-panic policy:** Clippy denies `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `todo`, and `unimplemented` workspace-wide. Use `Result`/`Option` combinators or `.get()` for indexing. This is the most common CI failure for new code.

**Numeric safety:** `cast_possible_truncation`, `cast_sign_loss`, and `cast_precision_loss` are `deny`, not `warn`. A narrowing or sign-changing cast needs a per-site `#[allow]`/`#[expect]` with a comment saying why it cannot lose data.

**No stray output:** `print_stdout`, `print_stderr`, and `dbg_macro` are `deny`. The `decdn` CLI is a terminal UI and allows both print lints at its library crate root; everywhere else, use `tracing`. The few production sites that run before the subscriber exists carry a per-site `#[expect]` with a reason — except where the `eprintln!` is itself `cfg`-gated, which takes an `#[allow]` scoped to that block, because an `#[expect]` would go unfulfilled in the build that turns the `cfg` on.

**Say what you mean:** `elided_lifetimes_in_paths` and `unreachable_pub` are `warn`. Write `Foo<'_>` when the type borrows, and give an item inside a private module the visibility it actually has (`pub(crate)` / `pub(super)`) rather than a bare `pub`. Both are machine-fixable — `cargo clippy --fix --workspace --all-targets` applies them.

**`missing_docs` is `warn`:** every public item — including struct fields and enum variants — carries a doc comment. The `alloy::sol!` bindings are the exception: each generated block opts out where it is declared, so a new binding needs the same `#[allow(missing_docs)]` on its wrapper. New docs are link-checked too: the `doc` gate runs `CARGO_BUILD_WARNINGS=deny cargo doc --workspace --no-deps --document-private-items`, so a broken `[`Type`]` link fails the build.

**Unit tests live in their own file:** every test module — gated on `cfg(test)` or on the test-only `test-support` feature — whatever its name or size, is declared `mod <name>;` with its body in `foo/<name>.rs` for `foo.rs`, or `<name>.rs` beside a `lib.rs`/`main.rs`/`mod.rs`. Never inline, and never in `crates/*/tests/` for tests that need private access. `crates/e2e/tests/no_inline_test_modules.rs` fails the test run on an inline body. See [CONTRIBUTING.md § Unit test placement](CONTRIBUTING.md#unit-test-placement).

### Crate Structure

```
crates/
  node/         — daemon binary `decdn-node`: runtime bring-up, handlers, admin RPC server, dispatch limiter
  cli/          — user CLI binary `decdn`: every command a human types (see the Status note above for the group list); `dashboard/` is the Vite page `decdn dashboard` serves, which `build.rs` embeds (a fallback page without a Node build)
  common/       — shared types: config schema + resolver, identity loading, AdminRpc trait + DTOs
  protocol/     — shared types, wire format, ALPN message definitions (leaf crate, minimal deps)
  config-types/ — config-vocabulary value types (RetryPolicy, OriginUrl, OriginKind, Hash, PinnedHashes) shared by cache + common (leaf crate: serde + url + anyhow, no iroh-blobs / no AWS — #578)
  bao-range/    — iroh-blobs-free bao verified-range helpers (ADR 038): chunk-group alignment, range encode/verify against an untrusted pre-order outboard, size proofs (`verify_size_proof`, `encode_size_proof`, `size_proof_from_tail_wire`: the last 1 KiB chunk and its path to the root), plus the origin `.meta` layout (`.decdn/{hh}/{H}.meta`: size proof, sources and outboard in one object; `MetaHeader`, `encode_meta`, `meta_key`) and the writer-side encoder (`encode_outboard`, which yields the outboard and the size proof in one pass) shared by the cache reader and `decdn origin index` (#3038), plus the pull-side store contract a paid pull fills (`ingest`: `IngestStore`, `StreamStore`, `BaoRangeReader`, `StashedFault`, `HashMismatch`) and `ProvenSize`, which `client` drives and both `client` and `cache` implement, so neither depends on the other. Builds on `bao-tree` rather than `iroh-blobs`, so it stays a leaf (#823, #915, #578, #1904)
  seal/         — sealed-blob format (leaf crate: chunked ChaCha20-Poly1305 under per-epoch keys): `MasterKey` (publisher-held), `EpochKey` (opens one epoch of one object), `KeySet` (the keys a reader holds), `ContentId`, the 26-byte `Header` and the `Layout` that maps a proven ciphertext length to the plaintext length and chunk count; `SealWriter` seals a stream and `OpenReader` opens one (blocking `std::io`), over `ChunkCursor`, the chunk loop with no I/O that `client`'s reader shares. `testdata/vectors.txt` pins both formats against an independent implementation (`vectors.py`). The non-default `grant` feature adds `KeyServer`, which answers an `Entitlement`-approved participant with an epoch key HPKE-wrapped to its X-Wing key (X25519 + ML-KEM-768) and signed with both Ed25519 and ML-DSA-44, plus fixed-length byte encodings of `GrantRequest` and `Grant`; `client` and `cli` build without it, so neither links HPKE or ML-DSA. No other `decdn-*` crate, no async runtime, no network stack
  cache/        — cache engine wrapping iroh-blobs + origin pull-through, `CacheStore` (the store a paid pull fills: the node's miss pulls and the gateway's streams), plus the eviction driver loop that holds the store under its disk-aware ceiling (`eviction_driver::run`; the caller injects the free-disk probe and a per-release callback); keeps one size proof per blob (`CacheEngine::size_proof`), built from the local store or read from the origin's `.meta`, stored under a named tag while the store holds the blob (so it survives a restart) and dropped on eviction; the default `s3` feature builds `S3Origin` and links the AWS SDK, and `default-features = false` is the store-only build with neither
  client/       — reusable `cdn/client/v1` paid-pull requester (`open_dialled_pull`, or `open_progressive_pull_on` over a warm connection → `UpstreamPull`, driven by the gap-filling `drive`) + buyer-side channel open: signs the request, verifies the signed `StreamResponse`, pays cumulative vouchers at each interval, verifies every bao chunk group as it lands. A download keeps its verified bytes in an iroh-blobs file store beside its destination (`<dest>.decdn`), which a resumed download reads back and which is removed once the blob is exported; a bundle pull keeps one such store for all its entries (`<out>/.decdn-partial/store`), removed once a pull lands every entry. `BundlePuller::stream_blob` answers reads at any offset of one blob over the `Streamer`, paying for what is read plus a read-ahead, and keeps what it fetched in a scratch store until the reader closes. Shared by `node` (node-to-node miss pulls, #317) and `cli` (`decdn get` of a blob or a bundle); the `test-util` `stream_fetch*` wrappers drive the same loop into memory for tests. `unseal::UnsealReader` opens a sealed blob over any verified ciphertext reader and releases each plaintext chunk once its tag verifies, asking an `EpochKeys` source for each epoch's key
  ffi/          — `decdn-ffi` (`publish = false`): UniFFI bindings over `client` for applications in Kotlin, Swift and Python. `Client::get` downloads a `decdn:` URI (a blob through `BundlePuller::fetch_blob`, a bundle or one entry of it through `pull`), `Client::stream` reads a blob or one entry of a bundle at any offset (`BlobReader`, through `stream_blob`), and both pay with the application's own key, out of the `Funds` the call names: a publisher's, under its `dcap1:` token, or the key's own pool. One worker thread per client owns the runtime, the payment store and the endpoint. It runs the downloads and readers of one key one at a time, since two at once would sign competing vouchers, and those of different keys at once; `FundingListener` hears once of each capability that runs low, for `swap` to replace, of each pool of the key that another replaces, as a download starts or partway (from `BundlePuller::replacements`, as the download ends), and of a fault that does not end a download by itself. `Halt`, which only `napi` uses, stops clients at once as their process ends: a client thread that outlives the C exit handlers can abort it, from the crypto library. The `bindgen` feature builds the `uniffi-bindgen` binary that writes the bindings. `pyproject.toml` and `python/` make the `decdn` Python package of it, with maturin; the e2e journey `ffi_python` runs against that wheel
  napi/         — `decdn-napi` (`publish = false`): `ffi`'s API for Node.js, as a napi-rs addon with no logic of its own. `js/` is the TypeScript over it that applications import, `@decdn/client`: it picks the addon of the platform, keeps a started download alive, halts the clients as the process exits, and turns the addon's `CODE message` errors into `DecdnError`. `pnpm build` lays the npm packages out in `target/npm/node_modules`, and writes `js/native.d.ts`, which is tracked. `#[napi]` expands to `#[allow(unsafe_code)]`, so this crate alone denies `unsafe_code` where the workspace forbids it; `check_workspace_manifests.py` holds its other lints equal to the workspace's and refuses any mention of `unsafe_code` in its source. The e2e journey `ffi_node` runs against the packages
  incentive/    — shared payment pools, vouchers, and the `operator_registry` bindings (TOKEN deposit, participation, registration; config key `blockchain.operator_registry_address`) (alloy for Ethereum)
  reputation/   — reputation scoring (ADR 008): local per-peer EWMA only; no cross-node aggregation
  e2e/          — test-only (`publish = false`) cross-layer Rust↔contract fixtures (#1028): `ChainFixture` (anvil + the production `DeployProtocol` script), `NodeFixture` (daemon subprocess + admin RPC), `ClientFixture` (real paid client path). Test targets are gated behind the `anvil-e2e` feature (`gateway_sdk` and `gateway_sdk_python`, the TypeScript and Python SDK contract runs, behind `sdk-e2e` too)
contracts/      — Solidity contracts + Foundry (repo root, excluded from workspace; ships Token, BetaToken, OperatorRegistry, FeeRouter, PaymentPool, CctpSweepReceiver, OriginAssignment, ContentBlacklist, PublisherRegistry, DecdnGovernor with test suites, plus the DeclaredMbpsHistoryLib helper)
```

**Dependency flow** (normal deps; `→` reads "depends on"): `node → cache, client, incentive, reputation, protocol, common, bao-range`; `cli → cache, client, incentive, common, protocol, bao-range, config-types, seal`; `ffi → client, common, incentive`; `napi → ffi`; `client → incentive, common, protocol, bao-range, seal`; `incentive → common, protocol`; `cache → config-types, protocol, bao-range`; `common → config-types, protocol` (no longer `→ cache`, #578). Five true leaves — `protocol`, `config-types`, `bao-range`, `seal`, `reputation` — so the client SDK links no AWS SDK. The client SDK links the blob store (`iroh-blobs`, file store only) for a download's resumable store (#2881), so the CLI and the bindings built on it link it too. The CLI also links `cache` store-only (no `s3` feature) for the `decdn gateway` cache. `e2e` depends on most of the graph and nothing depends on it; likewise nothing depends on `cli` or `napi`. All three are sinks. This flow is enforced: `.github/scripts/check_crate_edges.py` holds it as a table (direct edges per crate, plus the transitive closures of `decdn-cli`, `decdn-ffi`, `decdn-napi` and the `decdn-client` SDK, resolved per crate with `cargo tree -p`, staying free of `iroh-blobs` (the client SDK and the crates built on it excepted)/`aws-sdk-s3`/`aws-config`, the `ring` crypto library, `jsonrpsee-server` — client builds link one TLS backend, aws-lc-rs, #2454 — and `hpke` and `ml-dsa`, which `decdn-seal` builds only under its `grant` feature) and runs in the `packaging` CI job and the `crate-edges` pre-commit hook. Changing an edge is a design change: update the table and this paragraph together.

`client` is the shared paid-fetch requester, and its edge into `node` is the one worth internalizing: **the daemon is itself a paying client on its upstream cache-miss leg**, so `node` takes `decdn-client` as a normal dependency and calls it as `decdn_client`.

The two node binaries share `common` for config schema, identity, and admin wire types — see [`adr/appendix-binaries.md`](adr/appendix-binaries.md) for the dockerd-style split rationale. Cache and incentive are independent — `cache` works without payment logic (useful for testing/local dev); the paid path lives in `client` instead. The only cycle-shaped edges are dev-only: `cli` dev-depends on `node`, `cache`, and `incentive`, while no library depends on `cli`.

### Wire Protocols (Core CDN)

| ALPN | Purpose |
|------|---------|
| `cdn/client/v1` | All discovery and paid delivery (client→node and node→node); a discovery open is a stream with no voucher |
| `cdn/dht/v1` | Content discovery via Kademlia DHT (see ADR 022) |

### Key Design Decisions

- Content is BLAKE3-addressed; clients verify hashes on received bytes
- A blob size is a fact: every size a node states carries a size proof, and nothing plans, allocates or pays from a size before its proof verifies (ADR 005 § Bounded byte ranges)
- No external origin URLs are ever exposed — origin backends (S3/R2/B2) are opaque per-node config
- All byte transfers are paid, including node-to-node cache-miss pulls. The one exception: a node quotes zero to the NodeIds in its `payment.free_peers` list, the operator's own nodes and gateways (ADR 005 § Quote rules)
- TOKEN for participation (a per-epoch burn from each operator's deposit, ADR 042), USDC for payments (dual-currency model)
- Payment is content-agnostic by design — no on-chain content gates. Compliance is enforced by the content blacklist that nodes follow, not by gating delivery on content.
- "Unnecessary at tens of nodes but earns its keep at scale" is not a valid reason to drop a feature. Drop-cases must hold at all scales.
- Domain crates (`cache`, `reputation`, etc.) define traits and hold no deployment branching. The `node` crate's wiring layer selects backends/implementations.
