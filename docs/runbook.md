# Operator Runbook

First-response steps for the failure modes operators hit most. Each section
names the symptom an operator sees first, then the metric or alert that
surfaces it, then the action to take. For the underlying protocol semantics,
follow the ADR cross-references.

Companion assets (the four dashboards and the alert rules live in
[`decdn/devops`](https://github.com/decdn/devops/tree/main/charts/decdn-node/files/monitoring)):

- [`grafana-dashboard.json`](https://github.com/decdn/devops/blob/main/charts/decdn-node/files/monitoring/grafana-dashboard.json) —
  fleet overview. Start here.
- [`dashboard-delivery.json`](https://github.com/decdn/devops/blob/main/charts/decdn-node/files/monitoring/dashboard-delivery.json) —
  serve leg, pull leg, cache and origin. Every refusal and failure reason.
- [`dashboard-chain.json`](https://github.com/decdn/devops/blob/main/charts/decdn-node/files/monitoring/dashboard-chain.json) —
  chain refresh liveness, registries, and both sides of the payment flow.
- [`dashboard-node.json`](https://github.com/decdn/devops/blob/main/charts/decdn-node/files/monitoring/dashboard-node.json) —
  one node at a time: host, transport, DHT, logs and traces.
- [`prometheus-alerts.yml`](https://github.com/decdn/devops/blob/main/charts/decdn-node/files/monitoring/prometheus-alerts.yml) —
  every rule carries a `component` label and, where a section below matches, a
  `runbook_url` annotation pointing straight at it.
- [`adr/architecture.md`](../adr/architecture.md)
- [`adr/appendix-observability.md`](../adr/appendix-observability.md) — full
  metric catalogue and alert rationale.

## Disk full

**Symptoms:** the node refuses every cache miss with `NotFound` and still serves
hits. The log has `free disk on the cache volume is low`. On a disk with no space
at all, the node can exit, and a restart can fail to open its stores.

The node stops storing while the cache volume has less than 2 GiB free
([ADR 040 § Low disk](../adr/040-cache-policy.md#low-disk)). It keeps evicting,
and it takes misses again by itself once 2 GiB are free. Allow one
`cache.gc_interval_sec` (default 300 s) for evicted blobs to leave the disk.

**Detect:**

- `decdn_disk_low` is `1` while the free disk is low.
  `decdn_load_shed_refused_low_disk_total` counts the refused misses,
  `decdn_serve_stream_midstream_low_disk_total` counts the streams that ended
  because their fill stopped, and
  `decdn_serve_stream_low_disk_stalled_total` counts the stalled streams that the
  node ended so that eviction can take their blobs.
- `df -h $cache_dir` against the configured `cache.cache_dir` — the
  host-level ground truth.
- In-node, `decdn_cache_bytes` (current on-disk footprint) against
  `decdn_cache_size_limit_bytes` (`cache.cache_size_mb`, less what keeps
  `cache.disk_headroom_mb` and never under 2 GiB free) shows headroom, and `decdn_cache_gc_bytes_reclaimed_total` shows
  eviction keeping up. That counter reads low: it misses blobs created and
  swept within one GC pass. A footprint pinned at the ceiling with reclaim
  flat means eviction is starved — confirm `cache.gc_interval_sec` is
  non-zero.
- If the footprint is small and the disk is still low, another process fills the
  volume. Give `cache.cache_dir` its own volume.

**Remediate:**

1. Prune the cache directory manually, **or** move `cache.cache_dir` to a
   larger volume, **or** provision more disk on the host. `cache.cache_size_mb`
   is enforced by the eviction driver (#1173) — to make the node hold less,
   **lower** it; raising it lets the cache grow and worsens disk pressure.
   Enforcement is indirect: the driver releases LRU blobs and the iroh-blobs GC
   sweep (`cache.gc_interval_sec`, default 300s) reclaims the disk, so a write
   burst can overshoot the ceiling until a sweep catches up — and with
   `cache.gc_interval_sec = 0` nothing is reclaimed and the ceiling is
   unenforceable (the node warns at startup).
2. If you moved `cache.cache_dir`, restart the node to pick up the new
   value. A reload (SIGHUP or `decdn node reload`) does not apply a
   `cache_dir` change.
3. If pruning manually, prefer evicting whole blob files — never truncate.
   Truncated bytes fail BLAKE3 verification on read, so the node cannot
   serve them.

## A store is dead

**Symptoms:** the node shuts down by itself and exits non-zero. The log has
`a store is dead; the node must restart` with `store="cache store"` or
`store="lane store"`, then `shutdown signal received` with `signal=store-failed`.

A store refuses every write after the first one that fails, most often because the
disk is full or faulty. Only a new process opens it again
([ADR 040 § A dead store stops the node](../adr/040-cache-policy.md#a-dead-store-stops-the-node)).
The shutdown still redeems from memory each lane that holds enough to redeem, for as
long as the shutdown sweep runs (15 s, of which it waits at most 3 s for the flush of
the lane store).

`decdn gateway` exits in the same way when its cache store dies, with
`the gateway's cache store is dead` in its last line.

**Remediate:**

1. Read the `error` field of that line. For a full disk, see
   [Disk full](#disk-full). For an I/O error, check the disk.
2. Let the supervisor restart the node, or start it by hand. A node that exits
   again at once cannot open the store: the cause still stands.

A node that only counts `decdn_cache_size_measure_failures_total` does not exit. One
cache entry that it cannot read fails each listing, and the node then enforces no
cache ceiling. The entry survives a restart: stop the node, move `cache.cache_dir`
aside and start it on an empty cache.

## RPC unreachable

**Symptoms:** startup fails fast with the existing `check_rpc_reachability`
error in `crates/node/src/runtime/mod.rs`; running nodes stop receiving
notice-list updates and stop being able to redeem lanes. Once
[#283](https://github.com/decdn/decdn/issues/283) lands, the
`decdn_rpc_healthy` gauge drops to 0.

A provider that passes the preflight but fails intermittently delays boot
rather than ending it: each boot-time chain read logs `boot chain read failed;
retrying after backoff` at `WARN` and retries. The daemon exits when the next
retry could not start before a shared 10-minute boot deadline (`gave up after
N attempts`), or at once on a deterministic fault (`deterministic failure, not
retried`: a wrong contract address, an ABI mismatch, a revert, a disk error
that decides a notice-list enforcement attempt). A best-effort
`PaymentPool.operatorBps()` read that gives up logs the same text but falls
back to the floor share instead of exiting. The node
serves nothing until the notice-list snapshot and its enforcement complete. The
metrics listener serves during boot: `decdn_node_boot_ready` reads `0` until
bring-up finishes, and `decdn_chain_boot_read_retries_total` rises while the
boot chain reads retry. The RPC preflight's own retries show only in its
`WARN` lines.

**Detect:**

- The node reads chain state with `eth_call` refresh loops only; it reads no
  event logs. A dead governance-chain endpoint stops every refresh on that
  chain at once: `decdn_blacklist_watcher_last_tick_timestamp_seconds`,
  `decdn_operator_registry_last_resync_timestamp_seconds` and (when
  `blockchain.origin_assignment_address` is set)
  `decdn_origin_seat_last_reseed_timestamp_seconds` stop advancing, and
  `decdn_blacklist_ledger_poll_failures_total`,
  `decdn_operator_registry_resync_failures_total` and
  `decdn_origin_seat_reseed_failures_total` rise together.
  All of them rising together points at the RPC endpoint rather than at any
  one loop. A stale watcher timestamp matters most: the node may serve a hash
  whose tag a followed list added since its last poll; see
  [ContentBlacklist compliance](#contentblacklist-compliance). Each failed
  refresh keeps the projection the node already has. The registry read tries
  again after a minute; the other loops retry on their next interval.
- `DecdnRpcErrorRatioHigh` fires when more than 10% of the node's JSON-RPC
  requests fail for 15 minutes, which catches a provider that is reachable but
  unreliable. `decdn_rpc_requests_total{method,outcome}` counts every request
  the node's providers send, and the "Chain RPC provider" row in
  `dashboard-chain.json` plots the rate, the error ratio and the p95
  latency by method, plus the failures by outcome. `rate_limited` means the
  provider plan is too small for the node's poll cadence; `transport_error`
  and `timeout` mean the provider is unreachable or overloaded. `rpc_error`
  on `eth_getBlockByNumber` can mean the provider does not support the `safe`
  block tag; `rpc_error` on `eth_call` can mean it keeps no state back to the
  `safe` block. The notice-list sync needs the `safe` tag and the state at
  that block. A provider that lacks either fails the notice-list read: a boot
  retries it until the 10-minute deadline, then exits.
- The `WARN` "the code read at the lagged snapshot block failed and the read
  at head succeeded; pinning the snapshot at head" usually means the provider
  keeps no state 256 blocks back. Each such line also counts
  `decdn_chain_snapshot_head_fallbacks_total`. A single line can also come
  from a passing provider error; a line on every registry and origin-seat
  re-read points at the provider's state window. The registry and
  origin-seat reads then pin at the head, where a load-balanced provider's
  upstream lag can fail them. At boot a failed read retries with backoff; on
  a refresh the node keeps its current view until the next successful read (the
  registry tries again after a minute, the origin seats at their next interval)
  and counts `decdn_operator_registry_resync_failures_total` or
  `decdn_origin_seat_reseed_failures_total`. Such a provider usually cannot
  serve the `safe` block either, so the boot then fails at the notice-list
  read (see above).
- A stale `decdn_origin_seat_last_reseed_timestamp_seconds`: see
  [Origin-seat set repair not running](#origin-seat-set-repair-not-running).
- Direct probe:

  ```bash
  curl -sS \
    -H 'content-type: application/json' \
    -d '{"jsonrpc":"2.0","method":"net_version","params":[],"id":1}' \
    "$RPC_URL"
  ```

  A `405 Method Not Allowed` response indicates an invalid endpoint URL
  (e.g. wrong path) rather than a provider outage — JSON-RPC 2.0 requires
  `POST`, so a 405 is the server saying the URL is wrong, not that it is
  down.

- Provider status page.

- A stale `decdn_operator_registry_last_resync_timestamp_seconds` (with
  `decdn_operator_registry_resync_failures_total` advancing) means the
  5-minute `getParticipatingNodes` refresh fails. One snapshot feeds both the
  participating set and the `NodeId → operator` bindings, so while it fails:
  - The cached participating set drifts from chain state and mis-admits
    DHT records.
  - The bindings of operators that join, and of newly seated origins, are
    missed, so this node does not find them as providers and rejects the
    origins' records.

  This loop is **not** covered by `decdn_rpc_healthy`. See
  [ADR 019 § Chain state reads](../adr/019-node-onboarding.md#chain-state-reads).

**Remediate:**

1. Rotate `blockchain.rpc_url` to a secondary provider in the config and
   restart.
2. For Arbitrum testnet, fall back to a public RPC
   (`https://sepolia-rollup.arbitrum.io/rpc`) — rate-limited; for production,
   use a paid provider.
3. After recovery, confirm RPC reachability is restored before considering the
   incident closed. (Notice-list sync liveness is tracked by
   `decdn_blacklist_watcher_last_tick_timestamp_seconds` — see
   [ContentBlacklist compliance](#contentblacklist-compliance).)

## Keystore will not unlock

**Symptoms:** a command or `decdn-node` startup exits with
`no keystore password source available (...)`, or with
`failed to decrypt eth keystore at <path>`.

**Sources, in precedence order.** Every command that touches the Ethereum
keystore consults the same three, and takes the first one that is **present**:

1. The `DECDN_KEYSTORE_PASSWORD` environment variable.
2. A password file: `--keystore-password-file` (env
   `DECDN_KEYSTORE_PASSWORD_FILE`) on `decdn-node run`, `decdn get`,
   `decdn pool`, the operator commands, and
   `decdn key-gen`. One trailing newline is stripped; other whitespace is
   part of the password.
3. An interactive prompt, when `stdin` is a TTY.

**Presence decides, not content.** A variable that is set supplies its value
even when that value is empty, and a file that exists supplies its contents even
when they are empty — an empty password is a real password. Only an *unset*
variable, a path that does *not exist*, and a non-TTY `stdin` fall through to
the next source. A path that exists but cannot be read (a directory, a
permission denial, non-UTF-8 contents) is an error rather than a skipped source.

**`decdn key-gen` refuses an empty password from `DECDN_KEYSTORE_PASSWORD`.**
Creating a keystore is unverifiable — a wrong password is only caught at the
next unlock — and a set-but-empty env var is almost always a shell expanding an
unset variable. To create an empty-password keystore on purpose, point
`--keystore-password-file` at an empty file. Loading (everything except
`key-gen`) still accepts an empty env password: a wrong one simply fails to
decrypt.

**Diagnose:**

- `no keystore password source available (...)` lists every source that fell
  through and why, including the password-file path that was tried. A path in
  that list is a typo, an unexpanded `~`, or a file the unit cannot see.
- `export DECDN_KEYSTORE_PASSWORD=` is *not* the same as
  `unset DECDN_KEYSTORE_PASSWORD`. The first means "use an empty password" and
  produces a decrypt failure against a keystore that has one; the second falls
  through to the password file.
- `failed to decrypt eth keystore at <path>` means a source *was* found and the
  password was wrong. A `warning: password file <path> ...` line says when a
  password file was not found and another source won, or when a set
  `DECDN_KEYSTORE_PASSWORD` shadowed the file — check it before changing the
  password file. The daemon logs the same warning through `tracing`.

**Resolve:**

- Headless hosts (systemd, containers) must reach source 1 or 2 — there is no
  TTY, so the prompt always falls through. Point
  `--keystore-password-file` at a `0o600` file the unit can read.
- Recreate the keystore with `decdn key-gen --force` only as a last resort: it
  archives the prior ciphertext to `keystore.json.bak.<ts>` but the node's
  on-chain identity changes with the key. Follow
  [Rotating operator keys](#rotating-operator-keys) instead.

## The admin RPC refuses a command

**Symptoms:** a `decdn node` command, or `decdn pool list` on the node's data
dir, ends with `admin at <url> refused the request`. `decdn node doctor` warns
that the server on the admin port refused the admin token. Doctor cannot tell
that server from another program that answers `401`, so it also warns about each
port in use.

The daemon writes a new token to `admin.token` in `identity.data_dir` at each
start (mode `0600`) and answers only a caller that sends it
([Binaries § Admin surface](../adr/appendix-binaries.md#admin-surface)). The
message names what is wrong.

**Remediate:**

- `permission denied`: run the command as root or as the node's user, for
  example
  `sudo -u decdn decdn node health --config /etc/decdn/node.toml`.
- `there is no token at <path>`: the command looked in another data directory.
  Run it as the node's user, set `DECDN_DATA_DIR` to the node's data directory,
  or pass the `--config` that names that directory. `sudo` looks in root's home
  when the config does not set `identity.data_dir`. The CLI cannot see the
  `--data-dir` flag of a running `decdn-node run`, so a node started with that
  flag needs `DECDN_DATA_DIR`. `sudo` drops the variable unless it stands after
  `sudo`: `sudo DECDN_DATA_DIR=<dir> decdn node health`. `decdn setup`, `decdn pool list` and
  `decdn node doctor` also take `--data-dir`.
- `is not this node's`: the node started again while the command ran, or
  `--admin-url` names another node. Run the command again, or correct the URL.
- `does not name 127.0.0.1`: the node listens on no other address, so the CLI
  does not send the token of the file. For a node on this host, use `127.0.0.1`
  or `localhost` in the admin URL. For another one, set `DECDN_ADMIN_TOKEN` to
  what the file on that node holds.
- The CLI cannot read the file, because it reaches the port through a tunnel or
  a port-forward: set `DECDN_ADMIN_TOKEN` to what the file holds. Set it again
  after each restart of the node.

Set an admin port other than the default in the config
(`observability.admin_port`), not only in the daemon's environment. The CLI then
dials the node's own port.

## ContentBlacklist compliance

**Symptoms:** a regional body has listed a content tag in its region's
`ContentBlacklist` list, the node follows that region, and the node may still
be caching, announcing or serving the hash. Protocol semantics:
[ADR 011](../adr/011-content-takedown.md).

The lists hold one-way tags, `tag = blake3::derive_key("decdn deny-tag v1", H)`,
never the content hash `H`. A list informs operators. An operator who ignores its
region's list answers to that region's law; the protocol has no on-chain penalty.
Network-wide removal is the publisher's action through origin attestations,
backed by the emergency authority's namespace suspension, so it needs no list.

**Which lists a node follows.** The canonical region of the node's own on-chain
`regionHint`, read again at each poll, plus every region in `[content] regions`
in local config (applied at restart). See
[ADR 011 § Followed regions](../adr/011-content-takedown.md#followed-regions).

**How a node learns about a listed tag.** `crates/node/src/blacklist_watcher.rs`
implements what
[ADR 011 § Node Behavior](../adr/011-content-takedown.md#node-behavior)
specifies. Absence of `blockchain.content_blacklist_address` is a hard startup
failure, so every paid-delivery node runs it. On boot it reads, at the `safe`
block, the `mutationCount`, its own `regionHint`, and the paged tags of each
followed region. After boot it polls every
`blockchain.content_blacklist_poll_interval_sec` (at most 5 minutes):
`mutationCount` and `regionHint` at the `safe` block, then `getMutations` for the
new records, applied in ledger order. The cursor is in memory only, so a node
returning after any downtime builds a new snapshot. The node never sends a
content hash to its RPC provider.

Enforcement has two steps, in order. The watcher first swaps in the new tag
set, so `CacheEngine::refuses` refuses a listed hash on every surface at once:
the client handler (discovery opens included), the DHT republisher, the fill
paths and the per-MB in-flight re-check. It then scans the held hashes and
durably evicts each one whose tag is listed (`CacheEngine::evict`, recorded in
`evicted.log`). Eviction is one-way: a later `removeTag` lifts the tag refusal
and leaves the eviction in place. Every one of these refusals reaches the client
as the one class `Declined`, so a client cannot tell which list a hash is on
(ADR 011 § `StreamRequest` Response); the node keeps the cause on its own
per-reason counters (`decdn_serve_stream_rejected_chain_hash_denied_total`,
`..._hash_denied_total`, `..._withdrawn_total`). The admin status field
`chain_deny_tags` reports how many tags the followed lists hold. A fail-closed
readiness gate keeps every ALPN listener shut until the first snapshot is
enforced, so a node refuses to serve rather than serve un-enforced.

Manual eviction (Remediate below) is therefore for a takedown notice you received
out of band, or for confirming the sync already acted. It is not the primary
mechanism.

**Detect:**

- Alerts in `prometheus-alerts.yml` (verbatim names):
  - `DecdnBlacklistWatcherStalled` (critical) — no successful ledger poll for
    several intervals; fires on the age of
    `decdn_blacklist_watcher_last_tick_timestamp_seconds`.
  - `DecdnBlacklistEnforcementFailing` (critical): an enforcement pass could
    not evict every held hash whose tag is listed. The tag refusal still stops
    serving, but the bytes stay on disk. The two alerts answer different
    questions: tag set enforced vs chain readable.
- `decdn_blacklist_ledger_poll_failures_total` rising means ledger polls fail;
  the next poll retries from the same cursor.
- The tick-age gauge above is the liveness coverage
  (`adr/011-content-takedown.md` § Node Behavior).
- Manual on-chain check: compute the tag of the hash from the notice, then ask
  `ContentBlacklist` whether the region lists it. The region key is the
  two-letter code left-aligned in `bytes32`:

  ```bash
  TAG=0x$(printf '%s' "$HASH_HEX" | xxd -r -p \
    | b3sum --derive-key "decdn deny-tag v1" --no-names)
  cast call "$CONTENT_BLACKLIST" "isTagged(bytes32,bytes32)(bool)" \
    "$(cast format-bytes32-string DE)" "$TAG" --rpc-url "$RPC_URL"
  ```

**Remediate:**

1. **Purge the blob.** Evict it from this node's cache:

   ```bash
   decdn node evict <hash> --dry-run   # pre-flight: size, pin status,
                                       # already-evicted flag — no mutation
   decdn node evict <hash>             # durable logical eviction
   ```

   The eviction is *logical*: it is recorded in `<cache_dir>/evicted.log`
   (durable across `decdn-node run` restarts) and blocks subsequent serves;
   the underlying bytes are reclaimed by the next GC sweep (`#518`,
   `cache.gc_interval_sec`). `--dry-run` is the pre-flight check before a
   DMCA/takedown action — confirm you have the right blob and catch a pinned
   hash or an idempotent re-run.

2. **Check the followed regions.** If the node should follow a region it does
   not, either correct the on-chain region (`decdn node update-region`; the
   node follows the new region at its next poll) or add the code to
   `[content] regions` and restart. A list the node does not follow does not
   change what it serves.

3. **If you believe the entry is wrong, raise it with the region's body.**
   There is no per-entry appeal contract. Only the body registered for the
   region can call `removeTag`: for it this is one transaction, no vote. If the
   body will not act, the foundation replaces it with `deregisterRegionalBody`
   then `registerRegionalBody`, and the new body removes the tag. The foundation
   acts directly, with no vote and no timelock delay. A removal lifts
   the tag refusal only. The node's eviction of the blob stays in place.
   Semantics:
   [ADR 011 § Removing a wrongful entry](../adr/011-content-takedown.md#removing-a-wrongful-entry).

## Refusing clients by region

A node sees the IP of every client that connects directly. An operator who
must not serve some regions (for example under US sanctions law) lists them.
Compliance is the operator's duty, and this list is the operator's tool for it.
No firewall or proxy is needed.

1. Download a MaxMind-format database. The node does not ship one.
   - For country entries (`"KP"`), DB-IP Country Lite (free, CC-BY, about
     8 MB) or GeoLite2-Country (MaxMind account and licence key) both work.
   - For subdivision entries (`"UA-43"`, an ISO 3166-2 code), the database
     must carry subdivision codes. GeoLite2-City does. DB-IP City Lite lists
     subdivisions by name only, so the node refuses it with a subdivision
     entry at startup and at reload.
2. Set both keys in `[security]`:

   ```toml
   [security]
   deny_regions = ["KP", "IR", "UA-43", "UA-40", "UA-14", "UA-09"]
   geoip_database = "/var/lib/decdn/GeoLite2-City.mmdb"
   ```

   A country entry denies the whole country. A subdivision entry denies only
   that subdivision. In GeoLite2-City, Crimea is `UA-43` and Sevastopol is
   `UA-40`, so a rule for the Crimea region lists both. Donetsk is `UA-14` and
   Luhansk is `UA-09`.
3. Start the node, or send `SIGHUP`. A reload that cannot read the file, or
   that pairs a subdivision entry with a database without subdivision codes,
   fails as a whole and keeps the previous list.

A client whose IP maps to a listed region gets `Declined` on its request and
looks for another node. The count is `decdn_serve_stream_rejected_region_denied_total`.

To update the data, replace the file and send `SIGHUP`. The node re-reads the
file on every reload.

The node serves a client in these cases, because it has no knowledge of the
client's region:

- The client arrives through a relay. A relayed connection carries no client
  address. A client that later gets a direct path is judged on that address.
- The database does not list the address.

The filter is only as accurate as the database. Before you rely on a
subdivision entry, look up a few addresses that you know are in that
subdivision and check that your database tags them with its code.

A node keeps no log of client IPs for this check.

## Client IPs and logs

A client's NodeId is a persistent key, and the node sees the client's IP on a
direct connection. A log that pairs the two links every later session under
that NodeId to that IP. A client that connected once without its VPN stays
linked to its real address. A log that holds client addresses is personal data
under GDPR and Swiss data-protection law, so keeping less also reduces your
liability.

Keep NodeId-to-IP records only as long as you need them to run the node, and
delete them after that. Check these places:

- **The node's own logs.** At `info` level and above, the node does not log
  client addresses. At `debug` level it logs the client address when the
  dispatch cap refuses a connection or a handshake does not finish. Run `debug` only while you investigate.
- **Your firewall, load balancer and cloud flow logs.** These record client
  addresses whatever the node does. Set their retention to the shortest value
  that you need.
- **Your log shipper and metrics.** Check that nothing joins a NodeId to an
  address in a long-lived store.

## Node-to-node pulls never succeed (buyer wallet or pool)

**Symptoms:** `decdn_node_pull_attempts_total` climbs while
`decdn_node_pull_success_total` stays flat; origin pull-through volume is high
against content the fleet already holds; the node serves inbound requests
normally, so nothing else alerts. `DecdnNodePullNeverSucceeds` fires after 6h.

The node pulls from peers only with `cache.node_to_node_pull_through_enabled`
on. Absent, it is on for a node with no origin backend and off for an origin
node; `decdn node status` prints the resolved value on its `pull_through=`
line. With it off, the node never opens a buyer pool
or spends USDC on pulls, and the symptoms above do not apply. The buyer service
still starts. With `blockchain.buyer_max_approve = true` (the default), it gives
the `PaymentPool` an unlimited USDC allowance at startup, sending the `approve`
only when the current allowance is lower; that standing authorization stays in
place with pull-through off. Set it to `false` to manage the allowance yourself.
The service also publishes `decdn_buyer_wallet_usdc` and runs the reclaim sweep
for any pool it already owns. A paid miss fills from the
node's own origin backend; a node without one returns not-found.

The node's buyer leg is the one part of it that *spends*. It opens one
`PaymentPool` deposit of `blockchain.buyer_working_deposit_micro_usdc` (10 USDC
by default) and reuses it for every upstream pull. Two things break it.

**Cause (1): the operator wallet holds no USDC.** Every `openPool` reverts on
the ERC-20 transfer, so the node can pay no provider and every cache miss falls
through to origin.

1. Read `decdn_buyer_wallet_usdc`, and
   `decdn_pool_open_failures_insufficient_deposit_total` beside it, or the
   `pull_through=` line of `decdn node status`, which flags an empty wallet
   `(unfunded …)`. With pull-through on, the node also logs a warning at each
   read of an empty wallet. The balance is read once per reclaim sweep, so
   allow up to an hour after funding.
2. Send USDC to the operator address. Circle's Sepolia faucet is the testnet
   source (see [Testnet funds](#testnet-funds)); `decdn whoami` prints the
   address, given the keystore password.
3. No restart is needed — the next miss opens the pool.

A wallet with an old string-revert USDC reports the same shortfall through
`insufficient_deposit` rather than `contract_revert`; both mean fund the wallet.

**Cause (2): the node owns a pool it has forgotten.** The buyer-pool store lives
under `identity.data_dir`. If that directory is reset — a moved volume, a
re-provisioned host — the node loses the only local record that it owns a pool.
It reconciles against `PaymentPool.getPools` at startup and adopts the pool it
already owns, so this heals on its own; what follows is for confirming it, and
for recovering deposits stranded before it did.

**Read the node's pools with `decdn pool list --config /etc/decdn/node.toml`.** Two
unrelated buyer stores can sit under `identity.data_dir`: the daemon's
`buyer.redb`, and a client-owned `buyer-pools.redb` that `decdn get` and
`decdn pool` use. On a clean node host only the first exists. A running daemon holds an exclusive lock on its file, so
nothing can read it from disk; `pool list` on the node's data dir asks the daemon
over the admin RPC and names the file it read, so `pools=0` is always
attributable to one store or the other. With the daemon **stopped** the lock is gone, and that same `pool list`
reads `buyer.redb` off disk and marks the listing `(read from disk; no daemon
running)` — the post-mortem route after a crash. A crashed daemon may leave the
file needing redb's repair pass, which only a writer runs; start `decdn-node`
once and read it again.

**`decdn pool list --config /etc/decdn/node.toml --all` answers the question the stores cannot.** It
enumerates `PaymentPool.getPools` by the keystore address and shows every pool
in every lifecycle state, with its on-chain `deposit`, `totalRedeemed`, reclaim
window, and whether the local record tracks it. That is the view that survives a
reset `identity.data_dir`, because it reads no local file to produce the list.
It is read-only, so it is not refused on a node's data dir the way `close --all`
is. When the two views disagree, believe the chain: the disagreement is the
diagnostic.

1. Run `decdn pool list --config /etc/decdn/node.toml`, and `decdn pool list --config /etc/decdn/node.toml --all` beside it. The first
   reports every pool the daemon tracks, its deposit, and the per-lane amounts
   already signed away; the second reports every pool the wallet owns on chain.
   A pool in the second and not the first is a stranded deposit. Compare both
   against
   `decdn_buyer_pool_adoption_failures_total`: any increment means the node
   could not tell whether it already owned a pool and was about to open a second
   one.
2. The node adopts the newest solvent `Open` pool at startup, and on **every**
   boot it enumerates `getPools` to name deposits it is not using. Look for
   `this node owns further open payment pools it is not using`, which lists the
   stranded ids, and — only when an adoption happened — `adopted this node's
   existing on-chain payment pool`. The stranded warning fires whether or not
   anything was adopted.

   Absence of that warning only means "nothing stranded" **if the sweep
   completed**. A failed enumeration logs `could not enumerate this node's
   on-chain pools`, an unreadable individual pool logs `could not read an owned
   pool's state`, a tracked pool that the chain does not list logs `could not
   read the tracked buyer pool's on-chain status`, and an unreadable buyer store
   skips reconciliation entirely (`buyer pool store read failed before on-chain
   reconciliation`). Any of them means the answer is unknown, not clean — fix
   the cause and restart to re-run the sweep.
3. Recover those with `decdn pool close --pool-id <poolId>`, then
   `decdn pool reclaim --pool-id <poolId>` once the pool's `disputeWindow` has
   elapsed (48-72h, governance-set). Both commands run their on-chain leg
   normally from a node host but leave the daemon's row alone — they cannot
   write a store the daemon holds — and say so.

   The daemon's own reclaim sweep reads only the pool its store tracks. Once a
   funding recovery step or a restart replaces a closing pool, run `reclaim` for
   it yourself. The startup warning does not name it, because it is no longer
   open: `pool list --all` does.

   If you closed the pool the daemon was using, restart `decdn-node`. Its
   bootstrap checks the tracked pool against the chain's open set, drops a row
   whose pool is no longer open, and adopts or opens a replacement
   (`the tracked buyer pool is no longer open on chain`). Until that restart the
   node keeps pinning its pulls to the closed pool. Its vouchers still redeem
   while the dispute window is open, and stop the moment it elapses — so the
   wedge is delayed, not absent, and the residual is refunded to the owner at
   `reclaim` either way. Confirm with `decdn pool list --config /etc/decdn/node.toml`.
4. `close --all` and `reclaim --all` are refused on a node's data dir. They
   enumerate from chain by keystore address, so on a node host they would close
   the pool the daemon is paying from right now. Name the stranded pools
   individually — `pool list --config /etc/decdn/node.toml --all` is how you find their ids, and it is allowed
   there because it sends no transaction and writes no pool record.
5. Lanes on an adopted pool resume from their on-chain watermark, so a provider
   still holding an unredeemed voucher is ahead of the node and rejects its next
   voucher. The rejection carries the last voucher the provider holds, and the
   node checks its own signature on it and resumes from there; no action.

**`decdn_buyer_pool_open_unresolved` at 1 means the node holds its pool open for
an `openPool` it could not confirm.** The submit returned no tx hash (the send
request failed in transport after the RPC node may have accepted it, or the RPC
node already held the transaction, counted its nonce as spent, or held another
transaction of this key at that nonce), or the receipt read failed, so the
transaction may still mine. The node opens no second
pool until the chain resolves it, and every cache miss that needs a pool is
refused as a local fault meanwhile. The node re-reads the chain every 5 s: a
receipt, or the account's nonce passing the open's, ends the wait. A nonce that
no transaction holds gets a fresh `openPool` at that same nonce, so at most one
of them escrows. `still holding the open slot for an unconfirmed openPool`
repeats every minute with the elapsed time and the last thing the chain said. A
gauge that stays at 1 means the RPC cannot answer, a pending transaction from
this key holds the open's nonce or an earlier one, or every re-send at that
nonce fails because the wallet cannot fund the deposit or the gas, or the
contract refuses the open. Read `last` in the repeating warning, then fix the
RPC, let that transaction mine, or fund the wallet. Do not restart to clear it:
a restart forgets the wait, and a transaction that mines after the restart is a
deposit the node does not track. The next restart adopts or reports it, unless
the store tracks a pool that the chain does not list.

**`decdn_buyer_topup_unresolved` at 1 means the node holds its top-up slot for a
`topUp` it could not confirm.** The submit returned no tx hash (a transport
failure, or the RPC node already held the transaction, counted its nonce as
spent, or held another transaction of this key at that nonce), or the receipt
read failed, so the transaction may still mine. The node sends no other `topUp`
until the chain resolves it. A low-water refill does nothing. A funding recovery
step that arrives meanwhile fails at once as a local fault and counts on
`decdn_node_pull_recovery_step_refused_total`, so a cache miss whose upstreams
all refuse it `Unfunded` fails fast instead of waiting out its deadline. A step
that joined the `topUp` before the settle began, during its receipt wait, still
waits for the outcome. The node re-reads the chain every 5 s. A receipt, or the
account's nonce passing the `topUp`'s, ends the wait and credits what escrowed.
A re-send that the pool refuses also ends it, once one block shows the nonce
unspent and the pool closing or closed. A recovery step then opens a new pool if
another read still shows that. A nonce that no transaction holds gets a fresh
`topUp` at that same nonce, so at most one of them escrows. `still holding the top-up slot for an
unconfirmed topUp` repeats every minute with the elapsed time and the last thing
the chain said. A gauge that stays at 1 means the RPC cannot answer, a pending
transaction from this key holds the `topUp`'s nonce or an earlier one, or every
re-send at that nonce fails because the wallet cannot fund the `topUp` amount or
the gas. Read `last` in the repeating warning, then fix the RPC, let that
transaction mine, or fund the wallet with USDC and gas. Do not restart to clear
it: a restart forgets the settle, and the node can send one more `topUp` while
the first is still pending. A `topUp` that mines after the restart raises the
pool's on-chain deposit without crediting the local row. `decdn pool list --config /etc/decdn/node.toml --all`
then shows a larger `deposit` for the tracked pool than `decdn pool list --config /etc/decdn/node.toml`
reports. The next refill or recovery step reads the pool first, credits that
surplus (`the chain held more than the pool row; credited the difference`), and
sends only what is still missing.

**`ESCROWED AND UNTRACKED` in the log means a deposit is, or may be, on chain and
the buyer store did not record it.** Search for it before you fund an empty buyer
wallet. The log line says `may have escrowed` when the node did not learn the
outcome of a `topUp`. Compare `decdn pool list --config /etc/decdn/node.toml --all`,
which reads the chain, with `decdn pool list --config /etc/decdn/node.toml`, which
reads the store. If the chain holds no more, no deposit is untracked: fund the
wallet.

The usual cause is a store that stopped taking writes, for example on a full
disk, and it refuses them until the node restarts. The node writes the store
before it sends a `topUp` or an `openPool`, so it sends no further deposit
meanwhile: a refill or a recovery step fails with `the buyer store refused a
write, so no topUp is sent`, and a miss that needs a pool fails with `the buyer
pool store refuses writes, so this node opens no pool`. Free the disk under
`identity.data_dir`, then restart `decdn-node`. The next refill or recovery step
credits an untracked `topUp` while the store still tracks its pool. If the store
tracks another pool by then, close and reclaim the pool of that `topUp` by its id.
The startup reconciliation adopts an untracked pool if the store tracks none, or
one that the chain shows closing or closed. If the store tracks
a pool that the chain does not list, nothing is adopted or named as stranded:
find the untracked pool with
`decdn pool list --config /etc/decdn/node.toml --all`, and move the buyer store
aside as the next entry says. Fund the wallet after that, if it is still short.

**`the chain shows no record of pool …, which this node knows as its own` means
the RPC lags.** The node sends nothing and opens no second pool, and the next
recovery step reads the pool again.

If the chain really lost the pool, after a reorg or a reset of a development
chain, the node does not recover by itself, and a restart does not help. Startup
keeps the row of a pool that `getPools` does not list, every miss goes on with
that row, and upstreams answer `NotFound`, which starts no recovery step. The only
way out is to move the buyer store aside:

1. Confirm that the pool is gone. Read `PaymentPool.getPool(poolId)` through
   another RPC endpoint (for example with `cast call`): a lost pool has the zero
   address as its owner. Do not go on while the RPC the node uses lags: a node
   with no store that is not shown its pool opens a second one.
2. Stop `decdn-node`, and move `buyer.redb` out of `identity.data_dir`. Move no
   other file: `lanes.redb` and `settle.redb` hold what clients owe this node.
3. Start `decdn-node`. It creates an empty store and adopts its newest open pool
   that still has funds. With none, the next miss that needs a pool opens one.

`buyer.redb` holds only the pools this node pays from, on every payment pool it
has used, with what it signed away on each lane. The deposits and the redeemed
amounts come back from the chain with the pool. What is lost is the record of
vouchers that the providers have not redeemed yet: a lane resumes from its
on-chain watermark, so such a provider rejects the next voucher. The rejection
carries the last voucher it holds, and the node resumes from that. A node that
accepts several payment pools also forgets which one it bought through, and can use another one. Its pool on the old one then stays
unused, with its deposit.

## Refusing paying clients (insufficient deposit)

**Symptoms:** clients report a blob as missing that this node holds; delivery
revenue flat while requests arrive; `decdn get` against this node returns
`delivery refused: NotFound`.

**Detect:**

- `DecdnRefusingPayingClients` (warning) —
  `rate(decdn_serve_stream_rejected_insufficient_deposit_total[10m]) > 0.1` for
  15 minutes. A raw rate, not a ratio: the exporter has no serve-attempt counter
  to divide by.
- The node's own throttled `warn!` ("refusing paying clients: pool's refundable
  remaining deposit below the reserved cost"), at most one per 5 minutes, carrying
  the pool id (`pool_id`), the remaining headroom (`headroom`), the amount reserved
  (`ceiling`), and how many refusals it suppressed since the last line
  (`suppressed`). Raise the log level to `debug` for one line per
  refusal — that one also carries the hash.
- Grafana panel **Payment-class serve refusals (all collapse to NotFound)**. Its
  series are a subset of the ten reject reasons that share that one wire code, so
  a client cannot distinguish them and the server-side counters are the only place
  the cause exists at all.

**Causes:** two, with different remedies, and the `insufficient_deposit` counter
alone cannot tell them apart — this is why the log line exists:

1. **Clients genuinely running dry.** Their remaining deposit, less the
   refundable floor `M`, cannot cover one chunk. Nothing is wrong with this
   node. Expect a low background rate.
2. **This node's pool read is older than an on-chain top-up.** The seller's view
   of a pool's deposit comes from a pool read that lives for 30 seconds,
   so a client that just topped up can be refused until the next read. A
   view that stays stale means the reads fail. Funded clients are being turned
   away and will route elsewhere.

A third, rarer cause: the operator's own
`blockchain.buyer_working_deposit_micro_usdc` is too small for the *upstream*
rate, in which case this node is the one being refused. (The node opens its
buyer pool at the working deposit and the low-water refill tops it back up on
reuse. When no upstream serves a pull at the current deposit, the
fill runs one funding recovery step, which `decdn_node_pull_recovery_step_total`
counts; see
[ADR 003 § Funding recovery](../adr/003-payments.md#funding-recovery).) Look for
`decdn_node_pull_refused_unattributable_total` climbing toward
`decdn_node_pull_refused_total` instead.

**Remediate:**

1. Distinguish the two causes. Take `pool_id` and `headroom` from the `warn!`
   line: `headroom` is the pool's remaining deposit as the node sees it, less the
   refundable floor `M` (`blockchain.pool_min_remaining_deposit_micro_usdc`). Read
   `PaymentPool.getPool(poolId)` on-chain (for example with `cast call`) and
   compute `deposit − totalRedeemed − M`. If that exceeds
   `headroom` — typically after a recent `PoolToppedUp` — the node's view is
   stale: cause (2).
2. For cause (2), check the payment-chain RPC: `decdn_rpc_requests_total` for
   `method="eth_call"` with an outcome other than `ok`. Failing reads usually
   mean the RPC endpoint is unreachable or rate-limiting; see
   [RPC unreachable](#rpc-unreachable).
3. For cause (1), no action. If the rate is high because many clients open dust
   pools deliberately, note that the refusal happens *before* any fill
   (#1519), so it costs this node nothing beyond the signature.
4. Do not raise a deposit floor to "fix" this. `PaymentPool.minDeposit` ships
   dormant at 0 and is governance-set
   ([ADR 003 § Deposit Economics](../adr/003-payments.md#deposit-economics));
   service is bounded by what a deposit funds, which is exactly what this refusal
   is enforcing.

## Participating set repair not running

**Symptoms:** none directly visible. The node keeps serving, discovering and
settling normally while the cached participating set drifts from chain state,
gating DHT record admission on stale membership. Records of a newly seated
origin also stay invalid here, even with a healthy seat set, until a registry
read learns the origin's registration.

**Detect:** `DecdnOperatorRegistryResyncFailing` on
`rate(decdn_operator_registry_resync_failures_total[15m]) > 0`, or
`DecdnOperatorRegistryResyncStale` on
`decdn_operator_registry_last_resync_timestamp_seconds` going stale, with
`operator registry re-read failed; keeping current projections` at `WARN`.

**What it means:** the node reads the participating set as one
`getParticipatingNodes` snapshot every 5 minutes and within seconds after each
7-day epoch boundary (chain time). With it, the node reads by address the
registration of each seated origin that has no run. A seated operator with no
registration is left out, with a `DEBUG` line that names it. A newly seated
origin brings the next read forward, at most once a minute. A failed read keeps
the projection the node already has. A failed periodic or early read also bumps
the counter and tries again after a minute; a failed boundary read logs at
`DEBUG` and tries again after 10 seconds. A stale gauge with a flat counter
means the refresh loop itself stopped.

**Remediate:** check the RPC provider's `eth_call` path. The refresh runs on
its own when the provider recovers. A restart reads the snapshot at bootstrap
and is the fallback if the provider is healthy and the gauge stays stale.

## Origin-seat set repair not running

**Symptoms:** none directly visible. The node keeps serving while its
seated-origin set drifts from chain state. DHT records of an origin that lost
its seat stay valid here. Records of a newly seated origin stay invalid: this
node rejects their records (`decdn_dht_store_rejected_unattested_total`) and
drops them from its lookups (`decdn_dht_lookup_provider_unattested_total`), so
that origin's content is not discoverable through it.

**Detect:** `(decdn_origin_seat_last_reseed_timestamp_seconds > 0) and
(time() - decdn_origin_seat_last_reseed_timestamp_seconds > 30m)`, or
`increase(decdn_origin_seat_reseed_failures_total[1h]) > 0`, with
`origin seats: re-read failed; keeping the current set` at `WARN`. The gauge
reads `0` until the boot read completes, and stays `0` when
`blockchain.origin_assignment_address` is not set.

**What it means:** the node reads every origin seat as one snapshot every 10
minutes, and again (at most once a minute) when an attestation names an
operator the set does not hold. A failed read keeps the set the node already
has and bumps the counter. Read the gauge with the counter over the same
window, for example `increase(decdn_origin_seat_reseed_failures_total[30m])`:
the counter moves at most once per interval, so a short window shows a failing
loop as flat. A stale gauge with a rising counter means the reads fail. A stale
gauge with a flat counter means the refresh loop stopped (usually a panic: the
daemon's stderr carries a `panicked at` line) or one read pages for longer than
the window.

**Remediate:** with a rising counter, check the RPC provider's `eth_call`
path. The refresh recovers on its own when the provider recovers. Do not
restart while the provider fails: the boot read cannot finish either, and the
daemon exits once its 10-minute boot budget is spent. With a flat counter and a
healthy provider, save the `panicked at` line from the daemon's log, report it,
and restart the daemon. The boot read refills the set.

## Deposit low or operator lapsed

**Symptoms:** the node serves paid streams but peers stop storing records with
it and its vote weight stops. `decdn node health` shows
`registry_active: false`.

**Detect:** `decdn_operator_deposit_epochs_remaining` below
`blockchain.deposit_warn_epochs` (default 4) with
`operator deposit covers fewer epochs than blockchain.deposit_warn_epochs` at
`WARN`, or `decdn_operator_participating` at `0` with
`operator is registered but has no run` at `WARN`. The node sets
both gauges on each registry read. `registry_active: false`, the `seat=` line
of `decdn node status` (projected deposit, epochs left, burn per epoch), the
seat panel of `decdn dashboard` and the `operator.seat` check of
`decdn doctor` tell the same story. `decdn node deposit fund --dry-run` prints
the projected deposit (`deposit_before_base`), the effective capacity, the live
rate (`rate_base`) and `participating_since` (`0`: no live run). One epoch
burns `effective_mbps × rate_base`.

Participation is optional for an origin. A registered origin with no run
reads `seat=origin` in `decdn node status`, "Origin" in the dashboard seat
panel, and passes `operator.seat` in `decdn doctor`. Its node reads
`decdn_operator_deposit_epochs_remaining` as `i64::MAX` and logs no
`has no run` warning. `decdn doctor` reports a namespace that the
config backs but that does not seat the operator (`operator.origin_unseated`),
and a namespace that seats the operator with no backend
(`operator.origin_unbacked`).

When the registry answers but `OriginAssignment` does not, the commands still
show the deposit and say why the seats are missing: `operator.origin_seats` in
`decdn doctor`, and `seated_namespaces=unread seats_unread_reason="..."` in
`decdn node status`. An operator with no run whose config backs no namespace
then reads `no_run`: it is lapsed, or an origin whose seats could not be read.
If the reason says that the contract and the CLI are from different versions,
use a `decdn` release that matches the deployed contracts, or correct
`blockchain.origin_assignment_address`. A retry does not help.

**What it means:** each 7-day epoch, `OperatorRegistry` burns
`max(declaredMbps, floor) × k × totalSupply / 1e18` from the operator's
deposit
([ADR 042 § The burn](../adr/042-participation-and-capacity-burn.md#the-burn)).
An operator participates in an epoch only when its deposit paid it. At the
first epoch the deposit cannot pay, the operator lapses: it leaves the DHT and
holds no vote weight. A lapse is sticky. The operator stays out until it acts,
also when the rate later falls. Lapsed epochs are not charged, and the rest of
the deposit stays withdrawable. Payment is not gated: clients that reach the
node still pay it. A lapsed operator leaves the network capacity total only
after someone settles it, unless a withdrawal ended the run: that call takes
the capacity out of the total itself. Nodes have no incentive to settle a lapsed peer, and
no node-side keeper does it. The foundation, or anyone, settles lapsed
operators in a batch. Any caller can run
`decdn node poke <operator> [<operator>...]` to do that, or
`decdn node poke --all` to scan every operator with a run. It sends
`poke(address[])` for the lapsed operators that are not yet settled, up to 100
per transaction, and nothing when there is none (`--dry-run` prints the plan). Until
then the operator stays in the total, which raises the quorum and the vote cap
of every other operator. Settle lapsed operators promptly: an epoch that already
counted one keeps its higher vote cap. To take a lapsed operator out of the
quorum and out of the latest vote cap, settle at least two epochs (2 weeks)
before the snapshot of the proposal.

**Remediate:**

1. Top up: `decdn node deposit fund` (26 epochs at the live rate by
   default; `--epochs N` or `--amount X` to size it). A `fund` from the
   operator's own key for a registered operator with no run also starts a new
   run from the next epoch. To fund another operator from this wallet, pass
   `--for <addr> --amount X`. `--for` takes an amount, not an epoch count.
   The top-up must pay at least one epoch. Add `--dry-run` for a quote: it
   prints that operator's effective capacity (`effective_mbps`) and the live
   rate (`rate_base`), and sends nothing. One epoch burns `effective_mbps ×
   rate_base` base units; divide by 10^18 for `--amount`. A dry run whose
   amount is under one epoch, or over the wallet's balance, prints the quote
   and exits non-zero, and the refusal names the minimum. The rate can rise
   before the transaction lands, so pay a little more than the minimum. A
   top-up never starts a run, so follow it with step 2.
2. If the deposit already covers an epoch, start the run without new TOKEN
   with `decdn node deposit rejoin`.
3. The node participates again from the next epoch. Tenure, and with it the
   vote-weight ramp, restarts.
4. To lower the burn instead, `decdn node declare --mbps <n>`. The new
   capacity applies from the next epoch. A declaration also takes a cut of
   `minDeclaredMbps` that governance made after the run began: re-running
   `declare` with the same figure sends it when the figure is under the run's
   floor (`floor_cut=true`).

To leave for good, `decdn node deregister`, then
`decdn node deposit withdraw` (everything by default; `--to <addr>` sends it
elsewhere). A pause never blocks `fund`, `withdraw`, `rejoin` or
`deregisterNode`.

## Origin rescan probes faulting

**Symptoms:** the node advertises less content than it holds. Peers and clients
find some of its blobs through the DHT but not others, with no serve errors —
what is missing was never announced.

**Detect:** `decdn_cache_origin_probe_failures_total` or
`decdn_cache_origin_enumerate_failures_total` nonzero, with
`rescan_origins: origin size probes faulted` or `rescan_origins: enumerate
failed` at `WARN`.

**What it means:** a rescan resolves each candidate against the origin (one
bounded read of the header of its `.decdn/{hh}/{H}.meta` object per deduped
candidate) to decide what this node advertises. A candidate with no `.meta` is
not advertised; one whose header does not parse or whose size proof does not
verify is a permanent fault. Run `decdn origin index` on the origin root to
write the index again. A throttle window or
transport outage during that pass leaves candidates unresolved. Each read runs
once under the origin's presence circuit breaker; the rescan does not retry it,
and the next rescan reads it again. Failed reads for client requests count toward
the same breaker, so they can make a rescan fault.

A retry-eligible fault on a candidate an earlier pass indexed keeps that entry,
on the bet that the origin comes back. The bet has a cost: while it holds, the
node advertises content the origin may have stopped holding, and every request
for it is a refusal. A *permanent* fault — a revoked ACL, a symlink escape — is
not carried, because it would read the same on every rescan and hold the entry
until an operator intervened. A candidate first seen inside the fault window has
nothing to carry and is simply absent until a later rescan resolves it.

A 404 on the `.meta` object is "not held". A 403 is a permanent fault: the node
cannot tell a missing object from a refused one, so fix the origin's
permissions so that a missing key answers 404. A 5xx, 408 or 429 counts as a
retry-eligible fault.

The enumerate counter is the more severe of the two. A listing that fails
produces no candidates at all, so every hash discoverable only through that
origin leaves the announce set with no per-hash fault and nothing to carry
forward — only operator pins naming those hashes survive the pass.

**Remediate:** check the origin backend's own error and throttle rates. The next
successful rescan repairs the index on its own — at boot, on the
`cache.fs_rescan_interval_sec` timer, or on `decdn node reload`. Rescans are
serialized, so a slow one delays the next rather than stacking with it. A
sustained nonzero rate means the rescan cadence is racing a backend that cannot
serve it; raise `cache.fs_rescan_interval_sec` or the origin's request budget
rather than restarting.

## Origin presence budget spent

**Symptoms:** requests for content the node has not served lately are refused,
or content published in the last few minutes reads as not held, while content in
the cache still serves.

**Detect:** one of these counters rises:

- `decdn_cache_origin_presence_listed_absent_total`
- `decdn_cache_origin_presence_budget_refusals_total`
- `decdn_cache_origin_presence_known_budget_refusals_total`

**What it means:** unpaid requests ask for more than one origin root may read for
them. Each read of a `.decdn/{hh}/{H}.meta` object is billed, so each root has two
budgets ([ADR 005 § Request rate limiting](../adr/005-protocol.md#request-rate-limiting)):

- For hashes the node has not seen: 20 reads a second for S3 and 200 for HTTP. A
  flood of random hashes spends it. The node then answers from a listing of the
  `.decdn/{hh}/` prefix instead of reading.
- For hashes the node holds, pins or finds in a listing: 2000 reads a second. A
  flood of published hashes spends it.

What each counter says:

- `listed_absent` is the protection at work. Published content still serves. A
  blob published after the listing appears when the listing expires: one minute
  for each 1000 blobs of its prefix. Until then an origin-only node answers
  `Declined` for it.
- `budget_refusals` means the first budget is spent and no listing could answer,
  so the node refuses hashes the root may hold until the flood passes.
- `known_budget_refusals` means the second budget is spent. The node serves what
  its cache holds and refuses the rest of the root's content until the flood
  passes.

Clients see a refusal as `NotFound`, which they may retry. On an origin-only node
refusals also count in `decdn_serve_stream_rejected_load_shed_miss_total`.

**Find why there is no listing,** when `budget_refusals` rises:

- An HTTP origin has none.
- `decdn_cache_origin_presence_listing_failures_total` rises: list requests fail.
  A `listing failed` line at `WARN`, at most one a minute for each root, names the
  cause. For a permission error, give the node's credentials permission to list
  the bucket (`s3:ListBucket` on AWS). When the line has a `kept_age`, the last
  listing still answers, so content newer than that age reads as not held. After
  15 minutes the node refuses instead.
- A `too long to list` line at `WARN`: the root has more than about two million
  blobs.
- Neither: the listings are slow. One that takes longer than
  `cache.origin_probe_timeout_ms` (2000 by default) refuses the requests that
  wait for it, then answers later ones. Raise that setting. At `DEBUG`, a `listed
  an origin .meta shard` line gives the time each listing took.

**Act:**

- Against random hashes, pin the hashes that must serve (`cache.pinned_hashes`).
  The node reads pinned hashes from the second budget.
- Against published hashes a pin does not help by itself. Content in the cache
  keeps serving, so give the cache room for the content that must serve.
- To slow each peer that floods, lower `per_peer_rate_per_sec` and
  `per_peer_burst` under `[serve.rate_limit]`. That does not stop a flood from
  many NodeIds.

## Handshake flood

**Symptoms:** the node's memory grows by up to about 800 MB and does not shrink
until a restart. New direct connections take one extra round trip. Open
connections keep working unless the flood fills the link or the CPU.

**Detect:** one of these counters rises steadily:

- `decdn_dispatch_address_validation_retries_total`
- `decdn_dispatch_handshake_timeouts_total`

**What it means:** many connection attempts do not finish their handshake. The
node closes each one after 10 seconds. It holds at most 3000 of them from direct
addresses that nothing proves, and answers the rest with a QUIC `Retry`, for which
it keeps no state
([ADR 005 § Connection lifetime](../adr/005-protocol.md#connection-lifetime)).
The rate of timeouts tells the two kinds of flood apart:

- **At most 300 a second:** the limits hold. The sender can forge its addresses,
  or it ignores the `Retry`.
- **More than 300 a second:** the senders proved their address or use a relay. The
  cap does not count them, so memory can grow past 800 MB.

**Act:**

- At most 300 a second: do nothing unless the flood fills the link or the CPU.
  Then ask the host or its upstream to filter it. Do not block the source
  addresses, because they can be forged.
- More than 300 a second: find the senders. Restart the node with
  `RUST_LOG=info,decdn_node::router=debug`. Each `handshake timed out` line with
  `proven=true` names one:
  - `Ip(…)` is a real address. Block it in the firewall.
  - `Relay { … }` names the relay and the sender's NodeId. A NodeId is free to
    replace, so report the flood to the relay's operator.

  These lines hold client addresses. Set the log level back when you are done
  ([§ Client IPs and logs](#client-ips-and-logs)).

While the retry counter rises, a client that dials two direct addresses of the
node at once can fail with `received an invalid Retry Token`, because of a fault in
its QUIC library. A new dial can succeed.

## Origin misses its own content

**Symptoms:** clients get `NotFound` or `Declined` for a hash the origin
directory holds; `decdn_cache_origin_range_faults_total` may climb.

**What it means:** each origin root carries a required `namespaces` list:

```toml
[[cache.origins]]
kind = "fs"
path = "/srv/dist"
namespaces = [7]
```

A miss with a non-zero request namespace reads only the roots that list that
namespace; a miss with no namespace reads every root. A seated origin signs one
attestation per namespace that a root holding the hash lists and that it holds
a seat in, in at most 4 namespaces per hash. A root whose list misses the
namespace neither serves nor attests there. The node serves from the publisher's own files, which the root's
`.decdn/{hh}/{H}.meta` objects name. A file changed or removed after the index
ran is skipped for another path the same `.meta` names when it is missing or
its first chunk group no longer verifies. A change past the first chunk group
fails the draw: the read fails bao verification, counts as an origin range
fault, and the root is tried last until the fault memo expires. When no named
path still holds the content, every draw from that root faults.

**Remediate:** check that `namespaces` names the namespaces the operator is
seated in, then `decdn node reload`. The reload applies the origin list to
misses that start after it, with no restart, so adding a publisher's store as
a new `[[cache.origins]]` entry drops no stream in flight. A reload whose new
store cannot be opened changes nothing and names the entry. After an upload, run
`decdn origin index <root> <path>...` on the paths it wrote: it indexes the new
content without reading the rest of the root. Run `decdn origin index <root>`
with no path to drop the sources of files changed or deleted since.

## Origin too slow

**Symptoms:** clients' downloads of content that only this node's own origin holds
end early, and a new request can end at the same place.

**Detect:** `decdn_cache_origin_range_timeouts_total` climbs.

**What it means:** one read from the origin, of the outboard or of a data window of
at most 4 MiB, took longer than its budget: `cache.node_pull_stall_window_sec` plus
the read's size at `cache.node_pull_min_throughput_bps`. The read fails and the
client's stream ends. At the defaults (20 s and 65536) a 4 MiB read has 84 seconds,
so an origin that delivers less than about 50 KiB/s does not keep up.
`decdn config validate` prints both values on its `origin_read_budget` line.

**Remediate:** check the origin backend and the link to it. If the origin is healthy
but delivers less than about 50 KiB/s, lower `cache.node_pull_min_throughput_bps`
below its rate and restart the node. `0` removes the bound, and then a stuck origin
holds a fill until the client gives up. The same key is the floor for upstream nodes
when node-to-node pull is on.

## Delivery hash mismatch

**Symptoms:** clients report corrupt or rejected blobs; a peer is serving bytes
that do not hash to the requested root.

**Detect:** the first two counters cover the bytes this node *buys*, the third
faults of its own origin, and the last the bytes it holds:

- `decdn_node_pull_corruption_total` — an upstream served hash-mismatched bytes
  for a paid pull. This is the one to watch: USDC was spent on wrong content.
- `decdn_node_pull_through_upstream_verify_failed_total` — an upstream's bytes
  failed bao verification while the node pulled a missed blob from it.
- `decdn_node_pull_through_errors_total` — the node's own origin faulted while
  the node looked up a missed blob: the lookup failed, or the kept size proof
  could not be read back. It counts no bytes from a peer.
- `decdn_cache_held_corruption_quarantined_total` — a held blob failed bao
  validation while the node served it. The node quarantines the hash: it stops
  serving and announcing it, and refuses requests for it on
  `decdn_serve_stream_rejected_withdrawn_total` until GC reclaims the entry.
  A rise means disk rot or tampering under the cache directory. With
  `cache.gc_interval_sec = 0` the corrupt bytes stay on disk. The quarantine is
  in memory: after a restart the node can serve those bytes again, until the next
  failed validation quarantines them.

The reference `DecdnNodePullCorruption` alert fires on any increase of
`decdn_node_pull_corruption_total` in an hour. The reference delivery
dashboard plots all four.

**Attribute:** `decdn_node_pull_{success,unreachable,corruption}_total` carry no
peer label. To find the peer behind a rise, run with
`RUST_LOG=info,decdn::reputation=debug`. Every recorded reputation outcome then
logs one `decdn::reputation` event with the peer's operator address, the outcome,
and the operator's new local score. A discovery open that fails before any answer
counts `decdn_node_pull_unreachable_total` and records no outcome, so it has no
such event. A rise in `decdn_node_pull_through_upstream_verify_failed_total` also
logs a warning that names the provider, at the default log level.
`decdn_node_pull_through_errors_total` names no peer. The daemon reads `RUST_LOG`
at startup, so restart it to set or change the value. While `RUST_LOG` is set, a
config reload (SIGHUP or `decdn node reload`) keeps that filter and does not
apply `observability.log_level`.

**Escalate if seen:** a mismatch means either a corrupted local store or an
origin (or upstream peer) serving bytes that do not match their address. Both
are data-integrity faults — see [ADR 002](../adr/002-content-addressing.md).

## Discovery / peer table degraded

**Symptoms:** node not discovering peers; clients stop selecting it; the DHT
records this node publishes do not reach its neighbours.

**Detect:**

- `DecdnNoActiveStreams` (warning) — `decdn_streams_active == 0` across all
  directions for 15 minutes (a discovery fault is one of several causes).
- `decdn_iroh_*` transport-level metrics for connection failures (registered
  under the `decdn_iroh_` prefix per `crates/node/src/metrics.rs`).

**Causes:** NAT traversal failure, firewall blocking the QUIC port, peer
identity rotation, host clock skew breaking TLS.

**Remediate:**

1. Verify the configured `network.bind_port` is reachable from the public
   internet. The node binds `0.0.0.0:<bind_port>` and `[::]:<bind_port>` in
   `crates/node/src/runtime/mod.rs::build_endpoint`, so there is no
   operator-tunable bind interface; fixes here are at the firewall, NAT,
   or port-forwarding layer. Open UDP `bind_port` for both IPv4 and IPv6.
   If the log shows `IPv6 bind failed`, the node is IPv4-only: enable IPv6
   on the host or register `/ip4/` multiaddrs only. Behind a port forward or
   a load balancer, set the public `IP:port` peers dial in
   `network.external_addrs` and restart the node (the key is not
   hot-reloaded): the node then counts that address as public at bring-up,
   and puts it in its pkarr record when a pkarr publisher runs (the n0
   default, or `network.discovery.pkarr_url`). Register it in the registry
   record with `decdn node update-multiaddrs --multiaddr
   /ip4/<public-ip>/udp/<port>/quic-v1`, one `--multiaddr` per configured
   address.
2. If a peer's iroh key was rotated, neighbours referring to its prior
   `NodeId` will not reconnect until they read the new identity from the
   on-chain registry. The node config carries no static bootstrap-peer list
   (`crates/common/src/config/types.rs` exposes `network.bind_port`,
   `network.relay_urls`, `network.external_addrs`, and `network.discovery`;
   the optional `network.discovery.peers` address book is keyed by `NodeId`,
   so a rotated key orphans its entry rather than bridging the rotation); follow
   [Rotating operator keys](#rotating-operator-keys) for the drained
   rotation procedure.
3. Inspect `decdn_iroh_socket_*` metrics for connect failures; high
   failure rates with low success rates indicate NAT/firewall problems
   rather than discovery-layer issues.
4. Verify host time is synchronised (`chronyc tracking` /
   `timedatectl status`). Skew greater than the QUIC handshake tolerance
   breaks every connection silently.

## Repointing at a redeployed PaymentPool

Every row of the node's payment stores is keyed by its `PaymentPool`
deployment: the payment chain id and the pool address (ADR 003 § Off-chain
voucher state persistence). A pool id repeats across deployments, so the key
keeps them apart. Changing a `[[blockchain.payment_chains]]` entry's `chain_id`
or `payment_pools` therefore drops nothing: the node serves the pools now
configured, and the rows of a pool no longer configured stay in `lanes.redb`,
`settle.redb` and `buyer.redb` untouched. To redeem the unredeemed vouchers of
such a pool, put it back in the list and restart. Do this before the capability
behind each voucher expires and, if the owner closes the pool, before its dispute
window ends: after either, the voucher pays nothing.

**Before repointing:**

1. While the node still points at the old deployment, set
   `blockchain.redeem_threshold_micro_usdc = 1` and restart it. The redeemer
   submits a chunk once the chunk's aggregate unredeemed total clears this
   floor (default 0.05 USDC). It also redeems an idle lane alone once the lane
   clears the chain's `redeem_idle_floor_micro_usdc` (default 0.02 USDC).
   Smaller lanes can stay unredeemed at the defaults, so
   `decdn_unredeemed_usdc` may never reach 0. A floor of 1 µUSDC lowers both:
   the self-tick (`blockchain.redeem_interval_secs`) redeems every lane whose
   pool can still pay — accepting that dust redeems at a gas loss.
2. Wait at least two `redeem_interval_secs` after the restart (the gauge
   shows its initial 0 until the first sweep runs), then wait for
   `decdn_unredeemed_usdc` to read 0 — near-zero is enough on a node that is
   still serving; the shutdown sweep is the final drain. With more than one
   accepted pool, do not rely on this gauge: it shows only the pool swept last.
   Wait instead for the `pending redeem` line of `decdn node earnings`, which
   sums the lanes of every configured pool, including lanes on a pool that
   cannot pay. Also check that
   `decdn_redemption_skipped_insolvent_total` stays flat across a sweep:
   lanes on a drained-but-`Open` pool are held, never enter the gauge, and
   are only redeemable after the payer tops the pool up. The counter also
   rises for a lane that a redemption would pay nothing, because its signer
   has no cap room left or the pool's larger claims take the whole balance.
   Such a lane stays in the gauge. While
   the pool is not in the list the node does not redeem them, so decide about
   them before proceeding. Then stop the node gracefully and confirm the log
   has no `shutdown redeem deadline elapsed` warning; if it has one, start the
   node on the old config and stop it again.
3. Update the config (new deployment, and restore
   `redeem_threshold_micro_usdc`) and restart.

Startup also verifies the configured deployment before touching the store:
`eth_chainId` must match the payment chain's `chain_id`, and each configured
pool address must hold code that answers `PaymentPool.operatorBps()` and
`PaymentPool.sweepDomain()`, views only `PaymentPool` declares. So a typo —
including a sibling contract pasted from the same deploy manifest — aborts
boot.

Each buyer row carries its own chain id and `PaymentPool` address, and the buyer
ignores a row from another deployment.

## A settlement ledger row that does not decode

`decdn node earnings` and `decdn node status` answer
`settlement ledger load failed: corrupt record … settlement ledger row at block
N log M does not decode` when a row in `settle.redb`'s `settlement_ledger_v3`
table is not in this binary's layout. The redeemer keeps landing redemptions
and keeps its paid watermarks; only the earnings figures are affected. The
ledger shares `settle.redb` with the sent `redeemMany` hashes the node reads
receipts for on boot, so do not move the file aside while a pool this node holds
unredeemed vouchers on is closing. Wait until `decdn_unredeemed_usdc` reads 0.
With more than one accepted pool the gauge shows only the pool swept last, so
watch that it stays 0 for at least two `blockchain.redeem_interval_secs`.
Then stop the node, move `settle.redb` aside and restart: the earnings history starts over, and
`covered_from` reads that boot. `decdn node earnings --address` still has the
chain's record.

## Sweeping the protocol share

Each `redeemMany` pays the operator share on the payment chain at once. The
pool keeps the protocol share as `pending(operator)` until a sweep sends it
over CCTP to the governance chain's `CctpSweepReceiver`, which deposits it into
`FeeRouter`, which pays it to the fee recipient in the same call. A sweep
earns no vote weight. `decdn node receive-sweeps` reports each received
sweep's deposit.

The daemon does not sweep: run it by hand, about once per epoch.

One sweep is a batch of 1 to 32 operators (`MAX_SWEEP_BATCH()`): one CCTP
transfer on the payment chain and one receive on the governance chain, whose
cost the batch shares. The pool sets no minimum, and `decdn node sweep` sends
any non-zero pending share. Run it when the share is worth the receive gas.
Operators with small shares batch them to split that gas. If Circle sets a
CCTP minimum fee, the messenger can refuse a total below it.

1. Check what each pool holds: `decdn node earnings` prints one `pool …` line
   per `PaymentPool` with the pending protocol share.
2. Send it: `decdn node sweep` reads the operator's `pending` on every
   configured pool and calls `sweep([operator])` where the share is non-zero.
   To share the receive with other operators, list them with
   `--with <address>` (repeat it for each). The command reads each listed
   operator's `pending`, leaves out an operator with nothing pending (the
   pool skips one too), and sends the batch when its total is non-zero:

   ```bash
   decdn node sweep --with 0xAbc… --with 0xDef…
   ```

   The command reads and plans every pool before it sends anything, so a
   failed read sends no transaction. For each pool with a share it prints the
   batch total, the number of operators in the batch and any listed operator
   it skipped. After the sweep it prints the transaction, the `SweepSent`
   total and bridge fee, and one line per swept operator with its share.
   `--json` gives the same data as JSON, with `pending` and
   `batch` in place of the count and the skipped list.
   `--pool eip155:<chainId>:<address>` sweeps one pool. The operator keystore
   pays the gas on each payment chain.

   `--dry-run` sends nothing. It simulates each pool's sweep. A sweep that the
   pool or the CCTP messenger would refuse reads `would_revert` with the
   reason, and the command exits non-zero.

   The command sends the pools' sweeps in turn and stops at the first sweep
   that fails. That pool's line reads `failed` with the error. Each later pool
   with a share reads `not_sent`. The command prints every line, then exits
   non-zero. A line keeps the `tx` of each sweep that was broadcast: pass a
   confirmed one to `receive-sweeps --tx`. A sweep whose receipt was not read
   can still confirm, so check its `tx` before a re-run. A re-run reads a
   share already swept as nothing pending.

3. Complete it on the governance chain: `decdn node receive-sweeps` scans each
   pool for the operator's `Swept` events (from the known deployment block, or
   `--from-block`). A batch another operator sent is found too, since
   `Swept` indexes each operator. For each sweep transaction the command reads
   the message and attestation from Circle's attestation service once
   (`blockchain.cctp_iris_url` or `--iris`; the sandbox
   `https://iris-api-sandbox.circle.com` on testnets) and calls
   `CctpSweepReceiver.receiveSweep` once for the whole batch. Each line names
   the batch size and the operator's share. A standard transfer waits for
   source-chain finality, so the attestation can stay pending for many
   minutes: the command waits about half an hour, then reports `pending`, and
   a re-run completes it. A sweep already received, by this operator or
   another one of the batch, reports `already_received`. To complete one
   known sweep, pass `--pool <caip10> --tx <sweep tx hash>`.

The command needs `blockchain.cctp_sweep_receiver_address` (or
`--cctp-sweep-receiver-address`). `decdn node doctor` checks that each pool's
`sweepRecipient()` equals it: a mismatch means the pool belongs to another
deployment, and its sweeps land where this governance chain never sees them.

### CCTP outage

The protocol share travels from each payment chain to the governance chain
over CCTP standard transfers. An outage of CCTP delays the protocol share
only. It does not stop serving, payment or governance.

**What keeps working:**

- Clients pay and nodes serve. Each redemption pays the operator its
  `operatorBps` share on the payment chain, with no bridge.
- Nothing is lost. A sweep that already burned waits for its attestation,
  and standard CCTP messages never expire. A share not yet swept stays in the
  pool's `pending`.
- Governance keeps its quorum. Vote weight is declared capacity in
  `OperatorRegistry`, and quorum is a fraction of the network capacity total.
  A sweep gives no weight, so an outage changes neither.

**Detect:**

1. `decdn node receive-sweeps` reports attestations as `pending` for hours.
2. Circle's status page confirms the outage.
3. If Circle has paused the burn side, `decdn node sweep` reverts and the
   share stays in `pending`. Nothing needs undoing.

Governance needs no action during the outage.

**Recover:**

1. When attestations complete again, list the backlog with
   `decdn node receive-sweeps --dry-run`.
2. Receive the backlog with
   `decdn node receive-sweeps --pool <caip10> --tx <sweep tx hash>`. Messages
   never expire, so a later receive costs nothing.
3. Resume normal batched sweeps (`decdn node sweep`, with `--with` for the
   operators that share the receive).

**If CCTP leaves a payment chain for good:**

1. Deploy a `PaymentPoolBase` variant on another bridge that authenticates
   the source pool, and its governance-chain adapter (ADR 016 § Bridge
   adapters). `FeeRouter` does not change.
2. Nodes replace the old pool with the new one in
   `[[blockchain.payment_chains]].payment_pools`. Clients open pools on the
   new contract.
3. A share still unswept in the old pool stays there. Frequent batched sweeps
   keep that amount small.

## Rotating operator keys

An operator holds two keys: the iroh node key (the `NodeId`) and the
Ethereum key (the operator address, which also signs `operator_sig`). ADR 016
§ Operator keys and rotation lists what each rotation keeps and what it
resets. Rotate on a suspected leak (today), on a schedule, or on a host move.

**Order.** To rotate both keys, rotate the iroh key first, then the Ethereum
key, inside one drain. On a suspected Ethereum-key compromise, rotate the
Ethereum key at once and skip the iroh rotation unless that key is suspect
too.

**Drain first.** Before either rotation, run `decdn node drain` and wait for
`decdn_streams_active{direction="inbound"} == 0`. The gauge counts unpaid
discovery opens too. A stop before it reaches zero cuts requesters that were
about to pay, which costs local reputation with them.

### iroh key

`decdn node rotate-key --key iroh` generates the key, sends
`OperatorRegistry.bindNodeId(newNodeId)` from the operator address, and
installs the key at `node.secret` only after the `NodeIdBound` event
confirms. A failed transaction leaves the old key in place. The command does
not drain, stop or restart the node, and it works with the daemon down.

1. Drain, then stop the node.
2. Run `decdn node rotate-key --key iroh`. `--dry-run` prints a node id and
   writes nothing; that id belongs to a discarded key (`preview_key=true`).
3. Restart. Confirm `admin_v1_health` answers with `registry_active` true and
   `decdn_node_uptime_seconds` advances. Peers reach the new NodeId once
   their registry view has the `NodeIdBound` event.
4. Un-drain. Keep the old key offline for forensics only.

The deposit, run, tenure, declaration, lanes and reputation stay. The bind
epoch and the DHT routing-table position reset.

### Ethereum key

`decdn node rotate-key --key eth --new-keystore <PATH>` sends
`OperatorRegistry.migrate(newAddress, acceptance)` from the current
keystore. The new keystore signs the acceptance, which also accepts the
current operator terms (`--accept-terms` for a headless run). Both keystores
unlock from the same password source. The command checks the target, and that it
can read the origin seats, before it asks for confirmation. After the migration
it sends `OriginAssignment.pruneInactiveOrigin`
for each namespace that seats the old address, which needs
`--origin-assignment-address` or `blockchain.origin_assignment_address`.
Without one it moves no seat and warns. A re-run after a landed migration
reports `phase=complete` and moves any seat that is left.

1. Drain, then stop the node.
2. Redeem every lane that pays the old address, watching `decdn_lanes_open`.
   Then run `decdn node sweep` and `decdn node receive-sweeps` so the old
   address's protocol share is not left behind.
3. Create the new keystore and give the new address a small ETH float. It
   needs no TOKEN: the deposit moves with the call.
4. Run the command. Check the `Migrated` and `NodeIdBound` events. Each entry
   under `seats` has a `state`: `confirmed`, `gone` (another caller moved the
   seat first), `in_flight` or `maybe_broadcast`. Check the transaction of an
   `in_flight` or `maybe_broadcast` prune before a re-run. A namespace that is
   suspended has no seats to read; re-run after the suspension ends.
5. Keep the old keystore until every pool it owns or signs vouchers for is
   redeemed, closed and reclaimed, or its capabilities have expired. Pools do
   not move. Issue capabilities from the new key on every new pool.
6. Restart on the new keystore. Confirm `admin_v1_health` reports
   `registry_active` true. `decdn_pool_deposit_usdc` reads zero until the new
   key is paid on a pool.
7. Un-drain, and open outbound pools from the new address as needed.

Tenure restarts in the current epoch, and the new address holds no capacity
in that epoch. Local reputation at other nodes resets, because it is keyed by
the operator address.

A Safe can hold the operator address for the cold paths only, because
requesters verify `operator_sig` by EOA recovery (ADR 024 § Unimplemented —
Operator Custody While Serving). Rotating a Safe owner (`swapOwner`) changes
no address and keeps everything.

### Failure modes

| Symptom | Cause | Action |
| --- | --- | --- |
| `rotate-key --key iroh` exits non-zero with `parked_key=<path>` (`submitted=unknown` when the transaction may still be pending) | No receipt read within the 3-minute bound, an unreadable receipt, or no decodable `NodeIdBound` | The new key waits at `node.secret.pending.<node_id>`, not installed. If the transaction confirmed, move it over `node.secret`: no second transaction is needed. If not, delete it and re-run. An ABI-drift diagnosis means the binding probably moved |
| `decdn node health` reports `binding=mismatch`; the daemon logs a WARN at start | The key on disk was replaced with no `bindNodeId`. No participating address claims the served NodeId, so the DHT does not admit it | Run `decdn node rotate-key --key iroh --bind-existing`, or restore the key the binding names. Restart and confirm `binding=bound` |
| The node does not start after `bindNodeId` | Bad key install | Restore `node.secret.bak.<ts>`, run `rotate-key --key iroh --bind-existing`, restart |
| `bindNodeId` reverts `AddressMigrated` | The address migrated away | Rotate from the address `migratedTo` names |
| `bindNodeId` or `migrate` reverts `EnforcedPause` | The registry is paused | Wait for the unpause |
| `migrate` reverts `MigrationTargetUsed` | The new address registered, claims a NodeId, or migrated before | Create a fresh keystore and re-run |
| `migrate` reverts `InvalidAcceptance` | The operator terms changed after the command checked them | Update `decdn` to a build that ships the current terms, then re-run. An older build refuses with `operator terms mismatch` |
| `rotate-key --key eth` refuses with `the configured chain_id is <A> but its rpc_url serves chain <B>` | `--chain-id` or `blockchain.chain_id` is not the chain of the RPC endpoint | Correct the chain id or the endpoint, then re-run. The command sent nothing |
| `rotate-key --key eth` stops with `the origin seats of the old address could not be read, so this command sent nothing` | The RPC endpoint failed, or the `OriginAssignment` contract and the CLI are from different versions; the message says which | For an endpoint failure, re-run. For a version difference, use a `decdn` release that matches the deployed contracts, or correct the `OriginAssignment` address |
| `rotate-key --key eth` exits non-zero after sending | The command did not confirm the migration | Check the transaction, then re-run. A landed migration reports `phase=complete` |

## Testnet funds

**TOKEN.** Each testnet or beta operator receives one TOKEN budget, once:
a 100 Mbps seat for the length of the run at the launch `k`, plus a buffer.
The TOKEN holder sends it with
[`DistributeToken.s.sol`](../contracts/script/DistributeToken.s.sol) to the
list of operators. There are no top-ups on request. An operator funds its
deposit from the budget with `decdn node deposit fund`.

**USDC.** Circle operates the canonical Sepolia USDC faucet:
<https://faucet.circle.com>.

## Where to ask for help

- File or browse issues:
  [github.com/decdn/decdn/issues](https://github.com/decdn/decdn/issues).
- Architecture overview and ADR index:
  [`adr/architecture.md`](../adr/architecture.md).
- Observability metric catalogue:
  [`adr/appendix-observability.md`](../adr/appendix-observability.md).
- Monitoring assets: the reference dashboards and alert rules in
  [`decdn/devops`](https://github.com/decdn/devops/tree/main/charts/decdn-node/files/monitoring).
