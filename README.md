<!-- markdownlint-disable-file MD033 MD041 -->
<p align="center">
  <a href="https://decdn.org">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset=".github/assets/wordmark-dark.svg">
      <img alt="deCDN" src=".github/assets/wordmark-light.svg" width="150">
    </picture>
  </a>
</p>

<h3 align="center">A decentralized CDN. Anyone can serve bytes; clients pay per megabyte.</h3>

<p align="center">
  Operators cache and serve BLAKE3-addressed content over
  <a href="https://iroh.computer/">iroh</a> QUIC. Clients pay for every megabyte in USDC
  and verify every byte against its content hash, so any node can serve any blob without
  being trusted.
</p>

<p align="center">
  <img src="https://github.com/user-attachments/assets/422fa510-2844-4f27-b3ff-649a36711792" alt="decdn get pulling content from the deCDN testnet">
</p>

<p align="center">
  <a href="https://github.com/decdn/decdn/actions/workflows/ci.yml?query=branch%3Amain"><img src="https://img.shields.io/github/actions/workflow/status/decdn/decdn/ci.yml?branch=main&label=CI&logo=github" alt="CI"></a>
  <a href="https://github.com/decdn/decdn/actions/workflows/security.yml?query=branch%3Amain"><img src="https://img.shields.io/github/actions/workflow/status/decdn/decdn/security.yml?branch=main&label=security&logo=github" alt="Security"></a>
  <a href="https://github.com/decdn/decdn/actions/workflows/codeql.yml?query=branch%3Amain"><img src="https://img.shields.io/github/actions/workflow/status/decdn/decdn/codeql.yml?branch=main&label=CodeQL&logo=github" alt="CodeQL"></a>
  <a href="https://github.com/decdn/decdn/releases/latest"><img src="https://img.shields.io/github/v/release/decdn/decdn?sort=semver&logo=github" alt="Release"></a>
  <a href="https://crates.io/crates/decdn-cli"><img src="https://img.shields.io/crates/v/decdn-cli?logo=rust&label=crates.io" alt="crates.io"></a>
  <a href="https://docs.rs/decdn-client"><img src="https://img.shields.io/docsrs/decdn-client?logo=docs.rs&label=docs.rs" alt="docs.rs"></a>
  <a href="https://hub.docker.com/r/decdn/decdn-node"><img src="https://img.shields.io/docker/v/decdn/decdn-node?sort=semver&logo=docker&label=docker" alt="Docker"></a>
  <a href="Cargo.toml"><img src="https://img.shields.io/crates/msrv/decdn-client?logo=rust&label=MSRV" alt="MSRV"></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue" alt="License: MIT OR Apache-2.0"></a>
  <a href="https://discord.gg/vVbNswKVGX"><img src="https://img.shields.io/badge/chat-Discord-5865F2?logo=discord&logoColor=white" alt="Discord"></a>
</p>

<h3 align="center">
  <a href="https://decdn.org">Website</a> ·
  <a href="https://docs.decdn.org">Docs</a> ·
  <a href="https://stats.decdn.org">Network stats</a> ·
  <a href="https://discord.gg/vVbNswKVGX">Discord</a> ·
  <a href="https://x.com/decdn_">X</a>
</h3>

## ⚡ Try it in one line

Download Qwen2.5 0.5B Instruct, a 491 MB GGUF that runs in llama.cpp or ollama, from the
testnet. It takes about a minute on a 100 Mbps line. On macOS or Linux:

```bash
curl -fsSL https://up.decdn.org/decdn.sh | sh -s -- get 'decdn:d0a3eac609db6f49de12213574a302e42afd45f15b2cd89aa46b8a3e91f74d13/?ns=1'
```

On Windows, in PowerShell:

```powershell
& ([scriptblock]::Create((irm https://up.decdn.org/decdn.ps1))) get 'decdn:d0a3eac609db6f49de12213574a302e42afd45f15b2cd89aa46b8a3e91f74d13/?ns=1'
```

The file's SHA-256 is `74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db`, the
one [Hugging Face](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF) publishes. For a
bigger pull, Mistral 7B Instruct v0.3 is about 29 GB; either line takes its URI in place of
the one above:

```bash
curl -fsSL https://up.decdn.org/decdn.sh | sh -s -- get 'decdn:9194000d7b356650e6924a7746ec4afb0b705838b65913c0e46cba6b15af69e5/?ns=1'
```

The line installs `decdn` and asks you to pass one check in the browser (it opens the
link, or prints it). Then it downloads the bundle into its own `./<hash>/` directory and
verifies every byte on the way in. It refuses to overwrite a file it did not write itself;
add `--overwrite` after the URI to replace one. Run it again after an interruption and it
resumes. A sponsor pays for the transfer, so you need no wallet, keys, or account.
Later, `decdn self-update` moves the installed binary to the latest signed release.

The [catalogue on decdn.org](https://decdn.org/#try) lists more seeded content. To pay for
your own users' downloads the same way, [sign capabilities in your backend](docs/sponsor.md),
behind your own gate; [the onramp](https://github.com/decdn/onramp) is a reference one.

## ✨ Features

- **Verified bytes, untrusted nodes.** Content is BLAKE3-addressed and the hash is a Merkle
  root, so any byte range verifies on its own, which makes resume and multi-source fetch
  safe ([ADR 002](adr/002-content-addressing.md), [ADR 038](adr/038-bao-verified-range-streaming.md)).
- **Pay per megabyte.** A client funds one shared `PaymentPool` in USDC and pays each node
  with cumulative off-chain vouchers ([ADR 003](adr/003-payments.md)).
- **Anyone can serve.** Operators fund a TOKEN deposit, declare their bandwidth, register
  on-chain, then cache and serve content. Each epoch burns a small share of TOKEN supply per
  declared Mbps from the deposit ([ADR 001](adr/001-network.md),
  [ADR 042](adr/042-participation-and-capacity-burn.md)).
- **Multi-source fetch.** A large fetch spreads disjoint byte ranges across several
  holders and reassigns ranges as sources finish or stall
  ([ADR 039](adr/039-multi-source-parallel-fetch.md)).
- **Private origins.** S3, R2, B2, HTTP, and filesystem backends are per-node config. No
  origin URL is ever exposed ([ADR 002](adr/002-content-addressing.md)).
- **Signed and accountable.** Every quote and stream response carries the operator's
  signature, so a client can attribute it to a registered operator
  ([ADR 005](adr/005-protocol.md#signer-binding)). A publisher withdraws its content
  through origin attestations, and each node follows its region's notice list
  ([ADR 011](adr/011-content-takedown.md)).
- **Governed by capacity.** No TOKEN balance carries a vote. Vote weight is the capacity an
  operator pays the burn for ([ADR 036](adr/036-capacity-voting-weight.md)).

## 🧭 Status

Public testnet on Arbitrum Sepolia; production targets Arbitrum One. The contracts ship at
full production shape, with governance-tunable economics from day one
([ADR 016](adr/016-contract-interactions.md)). The implementation is Rust. Signed release
archives and container images ship with each
[release](https://github.com/decdn/decdn/releases/latest). Crates publish to crates.io, the
Python package to PyPI and the Node.js package to npm.

Wire, ABI, config, and storage formats change without compatibility shims until the
mainnet deployment. Many ADRs are still marked Draft, so the specification can change too.

## 📦 Install

```bash
cargo binstall --locked decdn-cli decdn-node   # needs cargo-binstall; installs the release archive
cargo install --locked decdn-cli decdn-node    # or build from source
docker pull ghcr.io/decdn/decdn-node     # daemon + CLI; mirrored to docker.io/decdn/decdn-node
docker pull ghcr.io/decdn/decdn          # CLI only; mirrored to docker.io/decdn/decdn
```

Each [GitHub release](https://github.com/decdn/decdn/releases) also carries
`decdn-${VERSION}-${TARGET}` and `decdn-node-${VERSION}-${TARGET}` archives (`.tar.gz`,
or `.zip` on Windows).
[SECURITY.md](SECURITY.md) explains how to verify each channel.

A `decdn` installed from an archive or by the one-liner updates itself:
`decdn self-update` fetches the latest release, verifies its `SHA256SUMS.minisig`
against a maintainer key the binary embeds, and replaces the binary in place. A binary in a
cargo bin directory (`cargo install`, `cargo binstall`), or one in a directory you cannot
write (the container image, a package), is refused with the command to run instead. Once a day, after
a command succeeds with the terminal as its output, `decdn` prints one line when a
newer release exists; `[self_update] check = false` in `node.toml` or
`DECDN_SELF_UPDATE_CHECK=0` turns that off. `decdn-node` never updates itself.

<details>
<summary><b>Running the container images</b></summary>

The `decdn-node` image runs the daemon and also carries the CLI, so
`docker exec <container> decdn node status` reaches the daemon's local admin
port, as the user that can read the daemon's admin token. The `decdn` image runs
the CLI. Mount your key directory and a working directory:

```bash
docker run --rm -it -v ~/.decdn:/home/decdn/.decdn -v "$PWD":/work -w /work \
  ghcr.io/decdn/decdn get decdn:<hash> -o blob.bin
```

Both images run as uid 1000. If your user has another uid, add
`--user "$(id -u):$(id -g)" -e HOME=/home/decdn`. Without a TTY, mount a file
that holds the keystore password and point `DECDN_KEYSTORE_PASSWORD_FILE` at it.

A maintainer signs the `SHA256SUMS` manifest that covers the release archives, and each
container image's digest file and SBOM. Artifacts on crates.io, PyPI and npm carry
no maintainer signature.

</details>

<details>
<summary><b>Build from source</b></summary>

You need the Rust toolchain that [`rust-toolchain.toml`](rust-toolchain.toml) pins
(`rustup` installs it automatically), a C compiler, and `make`.

```bash
git clone --recurse-submodules https://github.com/decdn/decdn.git
cd decdn
cargo build --release -p decdn-cli -p decdn-node
# Binaries: target/release/decdn and target/release/decdn-node
```

[CONTRIBUTING.md](CONTRIBUTING.md#development-environment) lists the full development
prerequisites, including Foundry for the contracts.

</details>

## 🚀 Quick start

### Fetch with your own wallet

A client uses its own keystore under `~/.decdn/client`, separate from any node identity
on the same host. Fund the address that `key-gen` prints with Arbitrum Sepolia ETH and
USDC.

```bash
decdn config init --client --output ~/.decdn/client.toml
decdn key-gen --output-dir ~/.decdn/client
decdn --config ~/.decdn/client.toml get decdn:<blake3-hash> --dry-run
decdn --config ~/.decdn/client.toml get decdn:<blake3-hash> -o ./blob.bin --receipt ./blob.receipt.json
decdn receipt verify ./blob.receipt.json
```

`get --dry-run` prices the pull from the rates the nodes sign when it opens an unpaid
stream to each, and pays nothing for a blob. It unlocks your keystore, because each open
names your pool. A bundle with no cached manifest lists no entries until you add
`--fetch-manifest`, which fetches the manifest with one small paid pull from your open
pool. With no open pool, that fetch stops before it opens one: add `--open-pool` to let
it, which escrows the working deposit (10 USDC by default) and pays gas, or fund a pool
first with `decdn pool open`. With or without the flag, an open pool that runs low gets
a top-up, which also escrows USDC and pays gas.
`get` prints the same estimate on one line before it starts. It ends with a receipt: the
bytes it verified, the nodes that served them, and the USDC it paid. `--receipt` writes
the nodes' signed answers and your vouchers to a file that `decdn receipt verify` checks
offline and `decdn receipt settle` updates once the nodes redeem
([appendix](adr/appendix-pull-receipts.md#appendix-pull-receipts)).

`get` pays each node it uses from a pool you own. It reuses your existing pool or opens one with a 10 USDC working deposit, and it tops the
pool up on-chain without prompting when the balance runs low. Fund the wallet with only
what you are willing to spend.

<details>
<summary><b><code>decdn:</code> URIs, node selection, and overwrite rules</b></summary>

A `decdn:` URI names a blob, a whole bundle, or one file of a bundle
([appendix](adr/appendix-bundles.md#decdn-uris)):

| URI | `get` pulls | `-o` is | Without `-o` |
|-----|-------------|---------|--------------|
| `decdn:<hash>` | the blob | a file, or `-` for stdout | `./<hash>` |
| `decdn:<hash>/` | every file of the bundle whose manifest has this hash | a directory | `./<hash>/` |
| `decdn:<hash>/a/b.txt` | that one file of the bundle | a directory, or `-` for stdout | `./b.txt` |
| any of these with `?ns=<id>` | the same, routed to a namespace's origins | the same | the same |

Without `-o`, a bundle or entry pull refuses to replace a file unless an earlier pull wrote it
there and it has not changed since. That earlier pull must be of the same entry, or have
written the same bytes. It also refuses a hidden path — one with a `.`-prefixed component —
outright; name the directory with `-o <dir>` to pull such paths. A new version of a bundle
has a new hash, so it lands in its own directory; to update the old directory in place, pass
`-o <the old bundle's directory>`: the pull replaces the files that changed and skips the
rest. `--overwrite` fetches every file again.

A blob URI replaces a file at `-o`, or a symbolic link there, once the blob is complete. The
file such a link names stays as it is. `get` keeps a partial download in `<file>.decdn/`, or
in `.decdn-partial/` inside a bundle's directory, and refuses one that is a symbolic link or
that holds one. To keep partial downloads on another disk, put the output there.

`get` opens an unpaid stream to participating nodes and pays on the one that holds the blob,
nearest first, cancelling the rest. When none holds it, `get` tries
participating non-holders nearest first. When a node holds it but no holder can serve, `get`
uses the non-holders too, one at a time. Each fills the miss from its own origin, or from a peer
if it has pull-through on. A node with neither answers not-found, and `get` moves to
the next. When no node serves a blob whose link names a namespace, `get` asks that
namespace's origins, if `blockchain.origin_assignment_address` is set. One pool pays every provider, so there is no per-provider setup. Use
`decdn pool {…}` to inspect, close, or reclaim a pool.

</details>

### Run a node

You need Arbitrum Sepolia ETH for gas, TOKEN for the deposit, and a keystore password source
for the headless daemon. The [operator guide](https://docs.decdn.org/run-a-node/overview)
covers [testnet funds](https://docs.decdn.org/run-a-node/testnet-funds), the deposit and the
burn ([ADR 042 § The burn](adr/042-participation-and-capacity-burn.md#the-burn)), and the
[full quickstart](https://docs.decdn.org/run-a-node/quickstart).

```bash
decdn config init            # writes ~/.decdn/node.toml: fill in the governance chain and payment pools
decdn setup --mbps 100 --region US --multiaddr /ip4/203.0.113.10/udp/4433/quic-v1
decdn-node run
decdn node health            # then: node status, node lanes, node earnings, node top
```

`setup` generates the node key and keystore when neither exists, shows the operator terms,
declares the capacity, funds the first deposit (26 epochs by default), registers the node,
and prints a go/no-go summary ([ADR 019](adr/019-node-onboarding.md)).

Run the `decdn node` commands that ask the daemon as the daemon's user: they read its admin
token from `admin.token` in its data directory. They look for that directory in
`DECDN_DATA_DIR`, then in `identity.data_dir` of the config (`--config`, else
`~/.decdn/node.toml`), then in `~/.decdn` of the user who runs the command. They cannot see
the `--data-dir` flag of a running `decdn-node run`. As root, or for a daemon started with
that flag, set `DECDN_DATA_DIR` to the daemon's data directory, or pass the `--config` that
names it. Where the file cannot be read, as through a tunnel or a port-forward, set
`DECDN_ADMIN_TOKEN` to what it holds. An admin URL with any address other than `127.0.0.1` or
`localhost` gets only the token of that variable. The token is new at each start of the daemon
([Binaries § Admin surface](adr/appendix-binaries.md#admin-surface)).

<details>
<summary><b>Deposit, pull-through, IPv6, and serving your own content</b></summary>

- **Deposit.** Each 7-day epoch, the registry burns `d × k × totalSupply` from the deposit,
  where `d = max(declaredMbps, floor)` and the floor is 100 Mbps at launch
  ([ADR 042 § The burn](adr/042-participation-and-capacity-burn.md#the-burn),
  [§ The floor](adr/042-participation-and-capacity-burn.md#the-floor)). The node joins the
  DHT from the epoch after its deposit covers one epoch. `decdn node deposit fund
  [--epochs N | --amount X]` tops it up (26 epochs by default). `--for <addr> --amount X` tops
  up another operator from any wallet: it pays at least one epoch and never starts a run.
  `decdn node deposit withdraw [--amount X] [--to <addr>]` takes back what is not yet burned,
  and `decdn node declare --mbps <n>` changes the declared capacity from the next epoch.
  `--dry-run` prints the live amounts (it unlocks the keystore first). A deposit that runs out
  lapses the node until the operator's own `fund` or `decdn node deposit rejoin`. Testnet
  operators receive one TOKEN budget: send your
  EVM operator address (`decdn whoami` prints it) through any channel on the
  [contact page](https://decdn.org/#contact).
- **USDC.** The node's own buyer pool pays for cache-miss pulls from peers (10 USDC working
  deposit by default). The node spends it only with
  `cache.node_to_node_pull_through_enabled` on, which is the default for a node with no
  origin backend and off for an origin node. `decdn node status` shows the setting and the
  buyer wallet's balance. With it off, or with no USDC to open the pool, a cache miss the
  node cannot serve from its own backend returns not-found
  ([runbook](docs/runbook.md#node-to-node-pulls-never-succeed-buyer-wallet-or-pool)).
  Circle's [testnet faucet](https://faucet.circle.com) dispenses it.
- **Keystore password.** Set `DECDN_KEYSTORE_PASSWORD` or pass `--keystore-password-file`
  ([runbook](docs/runbook.md#keystore-will-not-unlock)).
- **Network.** The node listens on UDP 4433 over IPv4 and IPv6, so a dual-stack host also
  passes `--multiaddr /ip6/<addr>/udp/4433/quic-v1`. Behind a port forward or a load balancer,
  set `[network] external_addrs = ["<public-ip>:<port>"]`: `decdn setup` registers it when no
  `--multiaddr` is given, and the node advertises it to peers. `--region` is an ISO 3166-1 alpha-2
  country code ([ADR 001 § Node Region Metadata](adr/001-network.md#node-region-metadata)).
- **Your own content.** Your files stay where they are. Index them in place with
  `decdn origin index <dir>`, which writes one `.decdn/{hh}/{H}.meta` per distinct file, then
  write the node config with `decdn config init --origin file://<absolute-dir>` (`--force`
  replaces an existing one) and set the origin's `namespaces` to the namespace ids it serves.
  For an S3 origin, run `decdn origin index s3://<bucket>/<prefix>`, or index a local
  directory and sync it, `.decdn/` included, to the bucket. After an upload,
  `decdn origin index <root> <path>...` indexes only the files you name, at a cost that does
  not grow with the root. Run `decdn origin index <root>` from time to time to drop the
  sources of files you changed or deleted.

</details>

### Publish content

A publisher creates a namespace and seats the registered operators that serve as its origins.
An origin registers with no deposit ([ADR 042 § Origins](adr/042-participation-and-capacity-burn.md#origins)).
`publish` moves no bytes. A client passes the namespace with `get decdn:<hash>?ns=<id>`,
and a node that misses the blob pulls it from one of the seated operators' origin backends
([ADR 005 § Namespace routing](adr/005-protocol.md#namespace-routing)).

```bash
decdn publish vet --signature 0x<approval>           # once per publisher wallet
decdn publish namespace create                     # prints the namespace id
decdn publish assign <namespace-id> <0xOPERATOR>...
```

The installed vetting policy decides who may seat origins
([ADR 011 § Vetting policies](adr/011-content-takedown.md#vetting-policies)). The testnet
runs the manual policy: a `VETTER_ROLE` holder, such as a publisher sign-up service, gives
the publisher a signed approval for its wallet address. `publish vet` submits it from that
wallet, which pays the gas. `assign` succeeds only after that.

<details>
<summary><b>Local devnet</b></summary>

To run without testnet funds, [`contracts/dev-deploy.sh`](contracts/dev-deploy.sh) starts
Anvil and deploys the full protocol, a mock USDC, and a TOKEN faucet. See
[CONTRIBUTING.md § Local deployment](CONTRIBUTING.md#local-deployment-anvil).

The `decdn-e2e` tests are runnable end-to-end journeys: onboarding, paid fetch, and
publishing. They need `cargo-nextest` and Foundry, and they drive the debug binaries, so
build those first:

```bash
cargo build -p decdn-cli -p decdn-node
cargo nextest run -p decdn-e2e --features anvil-e2e
```

</details>

## 🏗️ How it works

```text
┌─────────────────── on-chain (Arbitrum) ────────────────────┐
│  OperatorRegistry  TOKEN deposits · burn · node registry   │
│  PaymentPool       USDC deposits · voucher redemption      │
└─────▲──────────────────▲──────────────────────────▲────────┘
      │ deposit ·        │ fund · deposit · redeem  │ register · redeem
      │ close · reclaim  │                          │
┌─────┴──────┐    ┌──────┴───────┐    ┌─────────────┴─┐    ┌──────────────────┐
│   Client   │◄──►│  Cache node  │◄──►│  Origin node  │◄───┤ S3/R2/B2/HTTP/fs │
└────────────┘    └──────────────┘    └───────────────┘    └──────────────────┘
    ◄─► bytes one way, USDC vouchers the other (cdn/client/v1)
```

- **Nodes** fund a TOKEN deposit, declare their bandwidth, register on-chain, then cache
  and serve content. The node set is the set of operators that participate in the current
  epoch, read directly from `OperatorRegistry` ([ADR 001](adr/001-network.md),
  [ADR 042](adr/042-participation-and-capacity-burn.md)). Origin nodes register with no deposit.
- **Clients** pick nodes from their peer store or the on-chain registry by measured RTT,
  stream content, and pay each node with signed vouchers drawn against one pool deposit
  ([ADR 012](adr/012-client.md), [ADR 003](adr/003-payments.md)).
- **On a cache miss**, a node fills from its own origin backend if it has one. With node-to-node
  pull-through on (the default for a node with no origin backend), it can also pull from a
  peer and stream to the client at the same time. The node pays for that upstream pull from its own pool, like
  any other client: every byte transfer is paid.
- **Origin backends** (S3, R2, B2, HTTP, filesystem) are private per-node config. No
  origin URL is ever exposed ([ADR 002](adr/002-content-addressing.md)).

## 🧰 Commands

The node stack ships as two binaries, split like `dockerd` and `docker`
([appendix](adr/appendix-binaries.md)): **`decdn-node`** is the daemon, with one
subcommand, `run`; **`decdn`** is every command a human types. Run
`decdn <command> --help` for flags.

<details>
<summary><b>All <code>decdn</code> commands</b></summary>

| `decdn` command | Purpose |
|-----------------|---------|
| `key-gen`, `whoami` | Generate, then inspect, the Ed25519 node key and Ethereum keystore |
| `config {init,validate}` | Write a config file; check one before the daemon reads it |
| `setup` | Guided operator onboarding over `key-gen`, `node declare`, `node deposit fund`, and `node register` |
| `node {…}` | Admin of a running daemon (`health`, `status`, `lanes`, `top`, `evict`, `reload`, `drain`); the on-chain lifecycle (`declare`, `deposit {fund,withdraw,rejoin}`, `register`, `deregister`, `rotate-key`, `update-multiaddrs`, `update-region`); diagnostics (`doctor`, `lookup`) |
| `probe` | Open one unpaid `cdn/client/v1` stream to a node and print its signed answer: the quote, the proven size and the coverage |
| `get` | Paid pull over `cdn/client/v1` of what a `decdn:` URI names: a blob, a directory bundle, or one file of a bundle ([appendix](adr/appendix-bundles.md)); `--dry-run` prices it from the rates the nodes sign, before any paid byte |
| `receipt {verify,settle}` | Check the pull receipt `get --receipt` wrote, offline; add the on-chain redemptions that settle it ([appendix](adr/appendix-pull-receipts.md#appendix-pull-receipts)) |
| `pool {…}` | Client payment-pool lifecycle: `list`, `open`, `top-up` (`--watch` keeps refilling a pool that runs low, [docs](docs/sponsor.md#keep-the-pool-topped-up)), `set-issuer` and `revoke-issuer` (name or revoke a key that signs capabilities), `close`, `reclaim`, `assign` (sign a capability for another key, [docs](docs/sponsor.md#sign-a-capability)) |
| `publish {…}` | Publisher control plane: `namespace create`; seat and unseat authorized origins with `assign` and `revoke` |
| `seal`, `seal {key-gen,derive,open}` | Encrypt a file into a sealed blob, whose keys the publisher holds; make a master key, derive the key of one epoch, or decrypt a sealed blob on disk. `get --unseal` fetches and opens one ([overview](adr/architecture.md#sealed-content)) |
| `origin {import}` | Write local content into a local filesystem origin store, offline and config-free |
| `self-update` | Replace this binary with the latest release whose `SHA256SUMS.minisig` the embedded key verifies; `--check` only reports |

The global `--config <path>` selects the config file, and every `decdn-node run` flag also
reads a `DECDN_*` environment variable (`decdn-node run --help`). Every chain endpoint and
contract address comes from the config file, and each command also accepts it as a flag
(`--rpc-url`, `--*-address`). The payment commands (`get`, `gateway`, `pool`, `node
earnings`, `node sweep`, `node receive-sweeps`) name the governance chain with
`--governance-rpc-url` / `--governance-chain-id` and one `PaymentPool` with
`--pool eip155:<chainId>:<address>` and `--pool-rpc-url`. Operator terms accepted at registration live in
[`crates/cli/TERMS.md`](crates/cli/TERMS.md), embedded verbatim in the CLI.

</details>

## 📐 Architecture

For the full design, start at [`adr/README.md`](adr/README.md). It gives the reading order,
and [`adr/architecture.md`](adr/architecture.md) is the living overview.

<details>
<summary><b>Wire protocols</b></summary>

| ALPN | Purpose |
|------|---------|
| `cdn/client/v1` | All discovery and paid delivery, client→node and node→node; a discovery open is a stream that carries no voucher |
| `cdn/dht/v1` | Content discovery between nodes via a Kademlia DHT ([ADR 022](adr/022-content-discovery.md)) |

</details>

<details>
<summary><b>Crates and contracts</b></summary>

```text
crates/
  node/         — daemon binary `decdn-node`: runtime bring-up, handlers, admin RPC server, dispatch limiter
  cli/          — user CLI binary `decdn`
  common/       — config schema + resolver, identity loading, AdminRpc trait + DTOs, the `decdn` clap tree and the daemon's `run` flags
  protocol/     — wire format and ALPN message definitions (leaf crate)
  config-types/ — config-vocabulary value types shared by cache + common (leaf crate)
  bao-range/    — bao verified-range helpers and the origin-store layout (leaf crate, ADR 038)
  seal/         — sealed-blob format: encrypted blobs under per-epoch keys (leaf crate)
  cache/        — cache engine wrapping iroh-blobs + origin pull-through
  client/       — `cdn/client/v1` paid-pull requester and buyer-side pool open, shared by node, cli and ffi
  ffi/          — app bindings over client for Kotlin, Swift and Python (UniFFI)
  napi/         — the same bindings for Node.js, over ffi: the `@decdn/client` npm package
  incentive/    — payment pools, operator deposits, vouchers (alloy for Ethereum)
  reputation/   — local per-peer reputation scoring (ADR 008)
  e2e/          — test-only Rust↔contract fixtures (anvil + the production deploy script)
contracts/      — Solidity contracts + Foundry (excluded from the Cargo workspace)
```

The daemon is itself a paying client on its upstream cache-miss leg, so `node` depends on
`client` like any other consumer. The leaf crates keep the publisher CLI and the client SDK
free of any AWS SDK. `.github/scripts/check_crate_edges.py` enforces that boundary in CI.

The contracts cover the operator registry with its TOKEN deposits and burn, USDC settlement and the fee split,
capacity-weighted governance, content takedown, and publisher namespaces.
[`contracts/README.md`](contracts/README.md) lists each contract, and
[ADR 016 § Contract Inventory](adr/016-contract-interactions.md#contract-inventory) maps
how they interact.

</details>

<details>
<summary><b>Design at a glance</b></summary>

| Area | Design | ADRs |
|------|--------|------|
| Content | Blobs are BLAKE3-addressed, and the receiver verifies every byte. The hash is a Merkle root, so any byte range verifies on its own, which makes resume and multi-source fetch safe. Publishers may encrypt content before upload; key distribution stays outside the protocol. | [002](adr/002-content-addressing.md), [038](adr/038-bao-verified-range-streaming.md) |
| Discovery | Clients never query the DHT: they pick participating nodes from their peer store or the `OperatorRegistry` by measured RTT, and ask a namespace's origins when no node serves. Nodes find holders for a cache miss through the `cdn/dht/v1` Kademlia DHT; for a namespaced request, the on-chain origin set is the directory of last resort. Latency-driven proxy warming creates regional copies where demand is. | [012](adr/012-client.md), [022](adr/022-content-discovery.md), [037](adr/037-regional-proxy-warming.md) |
| Delivery | A large fetch spreads disjoint byte ranges across several holders, at most one per operator, and reassigns ranges as sources finish or stall. Cache admission and eviction are node-local. On a cache miss a node pays an upstream no more than it charges, unless its operator sets a higher limit. | [039](adr/039-multi-source-parallel-fetch.md), [040](adr/040-cache-policy.md), [041](adr/041-refuse-to-serve.md) |
| Payments | A client funds one shared `PaymentPool` and pays each provider with cumulative off-chain vouchers. Only the provider redeems its own vouchers, so a pool owner's close cannot understate what a node earned. A close starts a grace window in which nodes keep redeeming, and each node's periodic sweep redeems well inside it. | [003](adr/003-payments.md) |
| Tokenomics | USDC pays for bytes: the operator keeps 90% of each redemption, and the 10% fee goes in full to the fee recipient. Each epoch, an operator burns `max(declaredMbps, floor) × k × totalSupply` TOKEN from its deposit, so TOKEN supply only falls. Participation (a paid epoch) gates the DHT and vote weight. Governance moves `k` by at most 50% down or 20% up per epoch. Origins register free. | [026](adr/026-tokenomics.md), [042](adr/042-participation-and-capacity-burn.md), [016](adr/016-contract-interactions.md) |
| Enforcement | Every `StreamResponse` carries a secp256k1 EIP-712 signature by the operator's Ethereum key, and the client pays the address that signature recovers to. The client protects itself: it verifies every byte and signs the price into each voucher. The Ed25519 NodeId authenticates connections. A node serves a hash only under a live origin attestation, so a publisher withdraws content network-wide. Each node follows its region's notice list of one-way content tags. An operator withdraws the unburned deposit at any time, also during a pause. Reputation is a local per-peer EWMA. | [005](adr/005-protocol.md#signer-binding), [011](adr/011-content-takedown.md), [042](adr/042-participation-and-capacity-burn.md#the-deposit), [008](adr/008-reputation.md) |
| Governance | `DecdnGovernor` with a `TimelockController`. No TOKEN balance carries a vote. Vote weight is the capacity an operator pays the burn for, capped by a per-operator share of the network and ramped by tenure: each unit of capacity ramps over the time the operator paid for it in its current run of participation. A lapse ends the run. Weight counts only while the operator participates. Proposals that change the fee recipient or who may act on the protocol need two thirds of the votes cast and a 7-day delay. The process moves from admin key to bootstrap multisig to DAO; the contract set stays the same. | [009](adr/009-governance.md), [036](adr/036-capacity-voting-weight.md) |
| Evolution | Varint-length framing with per-read frame ceilings and one protocol enum per ALPN; a wire change updates every side in one release. Governance runs on Ethereum L1 and payments run on any admitted chain. | [005](adr/005-protocol.md#serialization), [chain admission appendix](adr/appendix-l2-deployment.md) |

</details>

## 📚 Documentation

| Topic | Where |
|-------|-------|
| Project overview | [decdn.org](https://decdn.org) |
| User and operator docs | [docs.decdn.org](https://docs.decdn.org) |
| Live testnet statistics | [stats.decdn.org](https://stats.decdn.org) |
| Protocol specification (ADRs) and glossary | [`adr/`](adr/), [`adr/glossary.md`](adr/glossary.md) |
| Operating a node | [Operator runbook](docs/runbook.md), [key rotation](docs/runbook.md#rotating-operator-keys), [restarting a node safely](adr/appendix-binaries.md#restarting-a-node-safely) |
| Monitoring | [Dashboards and alert rules](https://github.com/decdn/devops/tree/main/charts/decdn-node/files/monitoring) (in `decdn/devops`); [metric surface](adr/appendix-observability.md) |
| Contracts | [`contracts/README.md`](contracts/README.md) |
| Sponsored downloads | [`docs/sponsor.md`](docs/sponsor.md): sign capabilities in your backend; [decdn/onramp](https://github.com/decdn/onramp): the gate page and the `decdn.sh` / `decdn.ps1` installers |
| Releases | [RELEASING.md](RELEASING.md): cutting, signing, and publishing a release |

## 🤝 Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) covers the environment, build, tests, code style, ADR
conventions, the issue forms and the label scheme. Report security vulnerabilities privately as
[SECURITY.md](SECURITY.md) describes.

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your
option.
