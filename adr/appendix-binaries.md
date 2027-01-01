# Appendix: deCDN Binaries — `decdn-node` + `decdn` split

**Status:** Accepted

## Context

A deCDN deployment has two unrelated jobs:

- run a long-lived cache-node daemon (lives in containers, runs under
  systemd, reachable on QUIC `:4433` and metrics `:9090`), and
- run one-shot human commands an operator or publisher types in a
  terminal.

Threat surface, dependency footprint, and update cadence differ
between the two. A single fused binary forces every operator
deployment to ship publisher tooling, and every publisher install to
drag in the daemon's runtime.

## Decision

Adopt the dockerd shape. Two binaries, one shared support crate:

- **`decdn-node`** (`crates/node`) runs the daemon only. Its single
  subcommand is `decdn-node run [--config <path>]`. It is lean, easy
  to containerise, and has a minimal supply-chain surface.
- **`decdn`** (`crates/cli`) is the single human-facing CLI. It carries
  every command anyone types, including the `node` admin and on-chain
  subcommands. `decdn --help` lists them.
- **`decdn-common`** (`crates/common`) holds the types both binaries
  need: the TOML config schema and resolver, identity loading, the
  admin RPC trait and its DTOs, and the clap argument structs. It holds
  no runtime and no engine handles.

`decdn` has no `run` subcommand. Operators start the daemon with
`decdn-node run`.

### Why the `node` admin namespace lives on `decdn`, not `decdn-node`

Operator-local admin is loopback-only ([§ Admin surface](#admin-surface)).
The binary that sends a command need not be the daemon. It only runs on
the daemon's host. So the `node` namespace fits the user CLI: operators
do not track which binary owns it, and the daemon stays focused on
running. The commands read as `decdn node health`, `decdn node drain`,
`decdn node evict <hash>`, with `node` as the noun.

### Why a single shared `decdn-common`

Both binaries consume everything in `decdn-common`. Splitting it into
per-binary crates has no payoff.

### Why the metric prefix and OTLP `service.name` stay `decdn`

The Prometheus metric prefix and the OTLP `service.name` both read
`decdn`, not `decdn-node`. The reference alert rules and dashboards in
[`decdn/devops`](https://github.com/decdn/devops/tree/main/charts/decdn-node/files/monitoring)
match `decdn_*` and silently miss data on a prefix rename.

## Admin surface

A running node exposes a loopback-only JSON-RPC 2.0 server over HTTP
`POST /` on `observability.admin_port` (default `9191`; `0` disables
it). Other nodes and clients never use it. It is the one control
channel for a same-host operator: it reads live internal state and
triggers local actions such as drain and evict.

- The server binds `127.0.0.1` only. The bind address is not
  configurable.
- It answers a request only when the `x-decdn-token` header carries the
  node's admin token. It refuses any other request with `401` before it
  reads the body. This applies to every method, health included.
- The node makes a new random token at each start. It binds the port,
  writes the token to `admin.token` in its data directory, and then
  serves. If it cannot write the file, it does not start.
- On Unix, the file has mode `0600`. Root and the node's own user can read
  it, so they can use the admin surface. Another local user cannot. On
  Windows, the access list of the data directory applies to this file and
  to `node.secret`. Keep that directory private to the node's user.
- A web page cannot use the admin surface, because it does not know the
  token. Thus the server does not check `Host` or `Origin`, and an SSH
  tunnel or a port-forward works.
- The CLI reads the token from the node's data directory. `decdn setup`,
  `decdn pool list` and `decdn node doctor` use the data directory that
  they work on. Any other command looks in `DECDN_DATA_DIR`, then
  `identity.data_dir` in the config, then `~/.decdn` of the user who runs
  the command. The CLI cannot see the `--data-dir` flag of the daemon. For
  a daemon that has this flag, set `DECDN_DATA_DIR` for the CLI too.
- A CLI that cannot read the file, for example one behind a port-forward,
  takes the token from `DECDN_ADMIN_TOKEN`. This variable has priority
  over the file.
- The CLI sends the token of the file only to `127.0.0.1`, because the
  node binds no other address. It dials `localhost` at `127.0.0.1`. To any
  other address, `::1` included, it sends only the token of
  `DECDN_ADMIN_TOKEN`.
- Set an admin port other than the default in the config, not only in the
  environment of the daemon. The CLI then dials the port of the node.
- If the CLI finds no token, it still sends the request. A node that does
  not run then reads as a refused connection. The CLI explains the token
  only after a `401`.
- It refuses batch requests. A client sends one call per request.
- Method names carry the surface version (`admin_v1_…`), because
  JSON-RPC routes on the envelope's `method` field. Before mainnet, a
  breaking change edits the `v1` method in place.
- The traffic is plain HTTP, token included. Do not carry it across a
  network without an encrypted tunnel.

The `AdminRpc` trait in `crates/common` is the canonical method set.
One trait generates both the server and the client bindings, so the two
sides cannot drift.

## Restarting a node safely

A restart ends every open stream. A requester that was about to pay on
one loses that answer and goes to another node. It scores the failure
against this node's local standing
([ADR 008](008-reputation.md#adr-008-reputation-system)). To restart
without that cost:

1. Stop new inbound connections at the load balancer or firewall.
   `decdn node drain` is a graceful shutdown, equal to SIGTERM. It does
   not stop new connections.
2. Wait until `decdn_streams_active{direction="inbound"}` is zero on
   `/metrics`.
3. Shut down with `decdn node drain --wait`. It waits until the node
   reports no in-flight streams. If a supervisor starts the node again
   in this time, the new token ends the wait.
4. Upgrade and restart. Confirm with `decdn node health`, then re-enable
   inbound connections.

A stop without step 1 is not a fault. It only leaves that window open
for each stream a peer opens before the stop.

## Dashboard

`decdn dashboard` serves one read-only page on a loopback address that
shows the host's `decdn get` runs, its gateway and its node. The
dashboard process reads every source itself, and the page reads only the
dashboard's own token-gated `GET /_status`. Thus the node's admin token
never reaches a browser. The dashboard reads the node's token file again
before each round of reads, so the page continues after a node restart.

## Distribution

- **Container images.** Two stages of one Dockerfile build the
  container images:
  - `decdn-node` runs the daemon. It also contains the `decdn` CLI.
    An operator uses `docker exec <container> decdn node …` to reach
    the loopback admin port. This command runs as the daemon's user, so
    it can read the admin token.
  - `decdn` runs the CLI only. Publishers and clients use it.

  Each image copies its binaries out of the Linux release archives.
  It does not compile from source. The signed `SHA256SUMS` covers
  the archive, so it also covers the binary in the image.
- **Release archives** ship each binary as a separate tarball per
  target (Linux x86_64 + aarch64, macOS x86_64 + aarch64, Windows
  x86_64; `decdn` also on Windows aarch64).
- **Platform floor.** The Linux binaries link glibc dynamically. Both
  Linux targets build with `cross`, which sets the floor at glibc 2.31
  (Debian 11, Ubuntu 20.04, RHEL 8). See
  [ADR 000](000-language.md#consequences).
- **Self-update.** `decdn self-update` replaces the running `decdn`
  binary with the latest signed release. `decdn-node` has no
  self-update: operators deploy it through their own tooling.
