# ADR 012: Client Architecture, Bootstrap, and Trust Model

**Date:** 2026-04-03
**Status:** Draft

## Context

Clients are referenced throughout ADRs 001–011 — they pay for content, hold Ethereum keys that authorize fund movement, track the set of nodes from the on-chain registry, and decrypt content envelopes — but no ADR defines the client as a coherent entity. Four gaps block PoC functionality:

1. **Bootstrap** — how a client discovers initial peers. [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh) specifies registry query and retry, but interleaves it with node-specific concerns and omits client identity loading.
2. **Key management** — clients hold an iroh Ed25519 key (NodeId) and an Ethereum secp256k1 key. That key carries two roles the pool keeps separate: **owner** (opening pools, topping up, signing capabilities, receiving reclaims) and **voucher signer** (a capability-authorized key whose vouchers a node accepts). Generation, storage, and rotation are unspecified.
3. **Identity lifecycle** — [ADR 005](005-protocol.md#adr-005-wire-protocol) defines ephemeral NodeId-to-Ethereum bindings in `StreamRequest` but does not specify creation, rotation, or expiry.
4. **Trust boundary** — what the client verifies vs. trusts. Implied across multiple ADRs, never stated explicitly.

This ADR consolidates all client-specific behavior into one canonical specification.

## Decision

### Scope

This ADR targets **desktop and server clients** — POSIX or Windows hosts with filesystem access, a long-lived process, and the ability to run a QUIC stack and an Ethereum wallet (EOA or Safe):

- A writable home directory for `~/.decdn/` keys, peer cache, and download state.
- Direct UDP socket access for iroh QUIC and iroh-relay traversal.
- Either an OS keychain (production) or a local encrypted keystore file (PoC) for Ethereum key storage.

**A mobile application that embeds the client SDK is in scope as a sponsored client** ([ADR 039 § Client SDK funding signal](039-multi-source-parallel-fetch.md#client-sdk-funding-signal)). It holds no wallet and owns no pool. It pays with a delegated signer key that the SDK generates, and it keeps its state in a directory of the application's own storage. A mobile wallet that owns a pool is out of scope.

**Web clients (browser) are out of scope.** A page has no UDP socket for iroh QUIC and no file system for the keys and the download state. A page downloads through a [public HTTP gateway](appendix-gateway.md#appendix-public-http-gateway).

### Client Roles and Capabilities

A client is a lightweight QUIC endpoint that streams content and pays per MB. It is **not** a registered node and has no on-chain registration requirement. Capabilities:

- Opens `cdn/client/v1` connections to nodes for paid content delivery
- Picks the node to stream from out of the participating set it already knows — its persisted peer store, or the on-chain registry — and sends a discovery open to each candidate over `cdn/client/v1` ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens), [ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). It issues no `cdn/dht/v1` lookup: a node that lacks the blob resolves holders on the client's behalf through its own pull leg ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale))
- Ranks candidates by measured RTT only ([ADR 037 § Client selection policy](037-regional-proxy-warming.md#client-selection-policy-latency-driven-proxy-preference)); it keeps no reputation score and shares no observations with anyone
- Maintains a local peer store: registry-fed identity plus a per-peer latency EWMA and a failure-suppression stamp ([ADR 037 § Client RTT map](037-regional-proxy-warming.md#client-rtt-map-and-latency-discovery))
- Signs vouchers authorizing off-chain USDC payments, from a capability-authorized signer key the pool owner delegates (by default, a key the client derives for each data dir from the owner key)

### Bootstrap Procedure

Startup sequence from first launch to ready state:

```
1. Load or generate iroh identity key (see Key Management below)
2. Load Ethereum key from encrypted keystore
3. Query on-chain registry: paginated getRegisteredNodes(offset, 100) calls,
     starting at offset 0, incrementing until a page returns fewer than 100
     On failure: retry 3× exponential backoff (1 s, 5 s, 30 s)
     The budget is for the WHOLE read, not per page: a page that retries
     twice leaves one retry for every page after it. Per-page budgets would
     make the worst case 36 s × page-count, which scales with the size of
     the registry — something the caller cannot see or bound.
     Some failures are deterministic. The client reports them at once and
     does not retry them, because a repeat only spends the schedule:
       - no contract at the configured address
       - an ABI mismatch
       - a revert
       - a JSON-RPC invalid request, method or params error
       - an HTTP 4xx other than 408 and 429, without a `Retry-After`
         header
     An HTTP error with a JSON-RPC error body counts as a JSON-RPC error
     response. The client retries every other JSON-RPC error response. Providers
     report rate limits and upstream outages that way.
     The whole of step 3 is additionally bounded by the client's
     `--timeout-ms`, so the retry schedule can never be the reason a fetch
     appears to hang past the deadline the user set.
4. If the registry read fails (retries exhausted, or a deterministic failure):
     On stored peer identity present: fall back to the peer store, and tell
       the user the identity is cached and how old it is — those nodes may
       have deregistered or lapsed since it was last seen
     On no stored identity: exit with error —
       "Cannot reach bootstrap sources. Check network connectivity
        and RPC endpoint configuration."
5. Feed each peer's registry multiaddrs to iroh as direct-address hints;
     connect directly to a reachable peer, using an iroh relay only as the
     NAT-traversal fallback
6. Build node list from the resolved bootstrap peers
     (registry results, or the store's identity records on fallback)
7. Upsert identity for every returned node into the peer store
     A successful but *empty* read is the exception: it does not touch the
     store, since an emptied registry is no reason to discard the last
     known-good peer identities.
8. Begin periodic registry refresh (every 10 minutes)
```

The peer store is a directory of per-node JSON files under the resolved client data dir — `--data-dir`, else `[identity] data_dir`, defaulting to `~/.decdn/client` — so it moves with the rest of the client's state rather than living at a fixed path.

The on-chain registry is the sole discovery source. Nodes and clients both build their node list from it. The peer store's identity half — the last registry snapshot — covers a transient RPC outage. That snapshot includes each peer's last-seen `multiaddrs`, so an outage-fallback dial reaches a reachable peer directly, without iroh discovery ([ADR 001 § Node Discovery](001-network.md#node-discovery-registry)); a stale cached address loses the iroh path race but never fails a dial, so the store only ever speeds a fetch. The store's stats half — path RTT sampled from discovery opens, and quoted price from stream responses — lets a client route a fetch without a discovery round when it holds enough fresh candidates, going straight to a `StreamRequest` and taking price from the node's `StreamResponse`. The two halves of a record age on independent clocks: identity refreshes and prunes on the registry's own horizon (the periodic registry refresh of step 8), while stats age against the RTT map's own staleness TTL ([ADR 037 § Client RTT map and latency discovery](037-regional-proxy-warming.md#client-rtt-map-and-latency-discovery), `LATENCY_TTL_SECS`) — a record can carry fresh identity with stale stats, or the reverse. A client stays online only long enough to fetch, so it holds no long-lived network role. The store persists across invocations, so a later run can skip both the registry read and the discovery round.

Node-side registry interaction and bootstrap is in [ADR 019 § Step 3.2](019-node-onboarding.md#step-32--build-initial-node-view-from-on-chain-registry).

### Key Management

Clients manage two independent cryptographic keys.

#### iroh Identity Key (Ed25519)

- **Purpose:** Defines the client's `NodeId` in the peer mesh. Used for QUIC connection authentication on `cdn/client/v1`.
- **Generation:** Created at first startup via `iroh::SecretKey::generate()`.
- **Storage (PoC):** File at `~/.decdn/iroh_key`, permissions `0600`. No encryption — the file contains the raw 32-byte secret key.
- **Storage (production):** Platform keychain (macOS Keychain, Windows Credential Manager, Linux Secret Service API).
- **Rotation (PoC):** Not supported. Deleting the key file and restarting generates a new identity.
- **Rotation (production):** Generate a new key, reconnect to all nodes. The old NodeId becomes unreachable. Open payment pools are unaffected — they are keyed by Ethereum address, not NodeId.

#### Ethereum Key (secp256k1)

- **Purpose:** Signs vouchers (EIP-712) and ephemeral `BindNodeId` messages, or derives the key that signs them. Opens/closes payment pools (on-chain transactions) and signs capabilities that delegate signers. Only operators hold a TOKEN deposit (in `OperatorRegistry`); a client holds none.
- **Two roles:** the pool `owner` funds the deposit and signs capabilities; a **signer** signs vouchers.
- **Lane key per data dir:** by default, a client signs vouchers with a key it derives from the owner key and a random salt. The salt is in the data dir's `buyer-pools.redb`. The client does not store the derived key. It calculates the key again from the unlocked owner key on each run. The owner key signs a capability for the derived key on each connection. This capability has no cap below the deposit and no expiry. So two data dirs on one wallet share one pool, but each signs on its own `(pool, signer, provider)` lanes. Neither data dir folds over the watermark of the other. A data dir does not track the lanes of the other signers on the pool. Before it decides to top up, it reads the pool's deposit and `totalRedeemed` from chain and counts at least `totalRedeemed` as spent.
- **Cold owner, hot signer:** to split the roles further, the owner key stays cold and holds the deposit while it issues a capped, expiring capability to a hot signer key that is online at delivery speed. The split is decided per capability — the owner can delegate many signers, cap each, and retire any by letting its `expiry` lapse.
- **Generation:** `decdn key-gen` generates an owner key. The user can also use the keystore of an existing wallet. A sponsored client has no owner key. It generates its signer key, and a new one for each capability.
- **Storage:** An encrypted keystore file at `~/.decdn/eth_keystore` (Web3 Secret Storage format, EOA) — the documented default. A Safe or other smart-account address is accepted by every contract, since all contracts use `SignatureChecker`. A smart account cannot be *served* as a voucher `signer` — the node verifies bindings and vouchers off-chain by recovery only ([ADR 024 § Off-Chain Signature Verification — EOA Recovery Only](024-account-abstraction.md#off-chain-signature-verification--eoa-recovery-only)) — but it can own a pool and issue a capability to an EOA signer, in which case only the EOA is ever recovered and its vouchers are servable. A sponsored client keeps its signer key and the capability token in `delegate.json` in its data dir, permissions `0600`, with no encryption. The application has no password to ask its user for. The capability bounds the loss if the file leaks: its `spending_cap` and its `expiry`.

**High-frequency voucher signing needs a hot key.** A hash chain meters delivery between signatures ([ADR 003 § Hash-chain metering (PayWord)](003-payments.md#hash-chain-metering-payword)), so a 100 MB download needs two EIP-712 voucher signatures rather than one per interval. The frequency argument rests on the residual signatures — one per 255 MiB rollover, one per stream open, and one per close — and on holding a key hot at all. Hardware wallets require physical confirmation per signature (2–5 seconds each), which is infeasible.

The capability-authorized signer of [ADR 003 § PaymentPool](003-payments.md#paymentpool) fully answers this on the client side, without any account-abstraction machinery. A fresh EOA issued a capability is scope-limited to that pool's vouchers, bounded by its `spending_cap`, retired by its `expiry`, and needs no owner confirmation per signature — scope-limiting, a spending bound, *and* time-bounded revocation, more than an immutable per-channel pin gives. A high-value client keeps its owner key (EOA or Safe) cold on the deposit and delegates a hot EOA signer for delivery-speed signing. The client side has no residual that a smart account signing for itself would need; that residual is operator-only ([ADR 024 § Unimplemented — Operator Custody While Serving](024-account-abstraction.md#unimplemented--operator-custody-while-serving)).

#### Key Summary

| Key | Algorithm | Storage | Custody split | Rotation |
| --- | --- | --- | --- | --- |
| iroh identity | Ed25519 | `~/.decdn/iroh_key` (0600) | — | New key + reconnect |
| Ethereum | secp256k1 | `~/.decdn/eth_keystore` (encrypted) | Optional: cold owner (EOA or Safe) delegates a hot EOA voucher signer ([ADR 003 § PaymentPool](003-payments.md#paymentpool)) | Wallet-level; signer retired by capability `expiry` |
| Sponsored signer | secp256k1 | `delegate.json` in the data dir (0600) | The publisher owns the pool; the key holds a capped, expiring capability | New key for each capability |

### Identity Lifecycle

Client identity bindings are **ephemeral and per-connection**, per [ADR 003 — Off-Chain Ephemeral Binding](003-payments.md#off-chain-ephemeral-binding-for-clients) and [ADR 005](005-protocol.md#adr-005-wire-protocol).

**Lifecycle:**

1. **Startup:** Load iroh key (→ `NodeId`). Load the Ethereum key from the keystore (EOA). A high-value client loads a cold owner key and delegates a hot EOA voucher signer ([ADR 003 § PaymentPool](003-payments.md#paymentpool)); the signer is what signs at delivery speed.
2. **Connect:** Establish QUIC connection to a node via `cdn/client/v1`.
3. **Bind:** First `StreamRequest` on the connection includes `ethereum_address` and `binding_signature` — an EIP-712 `BindNodeId(nodeId)` signature.
4. **Session:** The node verifies the signature by recovering the signer from the fixed 65-byte form and comparing it against the claimed address; a smart-account binding is rejected fail-closed, so a client binds and signs with an EOA ([ADR 024 § Off-Chain Signature Verification — EOA Recovery Only](024-account-abstraction.md#off-chain-signature-verification--eoa-recovery-only)). It then caches the verified address for the connection's lifetime and refuses any request whose voucher `signer` is not that address; the address a voucher must recover to is the capability-authorized signer, not the binding ([ADR 003 § Off-Chain Ephemeral Binding](003-payments.md#off-chain-ephemeral-binding-for-clients)). Subsequent requests on the same connection omit these fields.
5. **Disconnect:** The node discards the cached binding. No on-chain state to clean up.

**Why the binding needs no nonce:** The ephemeral binding is not a replay vulnerability: the node uses it only for the authenticated QUIC connection on which it arrived, whose remote id is the signed `nodeId`. A replayed binding names a `NodeId` that only its key holder can authenticate as. No contract accepts a `BindNodeId` signature: on-chain `bindNodeId` ([ADR 003](003-payments.md#adr-003-payment-model)) authenticates the Ethereum key as `msg.sender`, so an off-chain binding cannot be replayed on-chain.

**Key rotation:** Generating a new iroh key and reconnecting produces a new NodeId. The client signs a fresh `BindNodeId` with the same Ethereum key and the new NodeId. Open pools and their lanes remain valid. A pool is keyed by `(owner, poolNonce)`, and a lane is keyed by `(pool_id, signer, provider)`. None of these is a NodeId.

**Key compromise response:**

| Compromised key | Impact | Response |
| --- | --- | --- |
| iroh Ed25519 | Attacker can impersonate client NodeId (connect to nodes) but cannot sign vouchers or move funds. | Generate new iroh key, reconnect |
| Ethereum secp256k1 (voucher signer) | Attacker can sign vouchers up to this signer's remaining `spending_cap` — and no further. Vouchers for a different signer, and every asset the owner holds outside this pool, are untouched. | The owner stops issuing capabilities to this signer and lets its capability `expiry` lapse (native revocation), so the exposure is bounded by the cap and retired at expiry — no on-chain move is needed against already-signed vouchers, which nodes redeem within the grace window regardless ([ADR 003 § Revocation](003-payments.md#revocation)). The owner may then `closePool` and `reclaim` the unspent remainder, and issue a fresh capability to a new signer. The default lane key of a data dir is not on disk, but it is in process memory, so it can leak without the owner key. A leak does not expose the owner key, but the cap and the expiry do not bound it: its capability has no cap and no expiry, and a registered capability does not change. So the exposure is every pool that authorized the key, up to the full deposit, later top-ups included. Waiting does not retire the key. The owner closes and reclaims those pools. Then the owner moves the data dir's `buyer-pools.redb` aside, so that the data dir draws a new salt and a new lane key. |
| Ethereum secp256k1 (owner) | Attacker can move the owner's balance, open pools in its name, and sign capabilities delegating any signer. It can also derive the lane key of every data dir, because the salt is not secret. | Close and reclaim every pool from the owner key and move to a new owner address. |
| Both | Full impersonation | Close and reclaim all pools immediately. Generate new iroh key. Use a new Ethereum address for future sessions. |

### Trust Boundary

#### Verified (trustless) — the client cryptographically validates these

- **Content integrity:** BLAKE3 hash verification on every received blob. A malicious node cannot serve corrupted data.
- **Voucher binding:** EIP-712 signatures on vouchers are produced by a capability-authorized signer key. The owner controls how much it authorizes (the `spending_cap`) and — since it issues the capability — who may sign and until when (`expiry`).
- **Rate commitment:** `StreamResponse` carries an `operator_sig` (EIP-712 secp256k1) over the response fields, binding the node's registered Ethereum identity to the quoted `rate_per_mb`. The client signs that rate into each voucher as `chunk_price`, and the node refuses a voucher at another price ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)). The client protects itself.
- **Node identity:** QUIC handshake authenticates the remote NodeId (Ed25519). The client knows it is communicating with the registered node.
- **Payment pool state:** On-chain, publicly verifiable. The owner can always close and reclaim; a node can always redeem its lanes.

#### Trusted — the client relies on external guarantees

- **RPC endpoints:** The governance-chain RPC returns correct registry data. A compromised RPC can return a fabricated node list.
- **Registry correctness:** The `OperatorRegistry` contract accurately reflects registered and participating operators. Enforced by EVM execution — trust in the chain, not any specific party.

#### Not trusted — the client does not rely on these

- Any individual node's self-reported metadata (region) beyond what is signed. The region claim only shortlists which registry candidates the client opens; it is never a rank key. The failover order is measured RTT, which a node cannot forge ([ADR 037 § Client selection policy](037-regional-proxy-warming.md#client-selection-policy-latency-driven-proxy-preference)).
- Reputation reported by other peers. The client ranks nodes solely from its own measured RTT and failure history; it consumes no reputation score, its own or anyone else's.
- Node availability promises beyond signed stream responses.

### Client Configuration

All client state resides under `~/.decdn/`, with the per-client data dir (`--data-dir` / `[identity] data_dir`) defaulting to `~/.decdn/client/`:

```
~/.decdn/
├── config.toml               # Client configuration
├── iroh_key                  # Ed25519 secret key (0600)
└── client/                   # the resolved client data dir
    ├── keystore.json         # Encrypted Ethereum keystore (Web3 Secret Storage)
    ├── buyer-pools.redb       # Buyer-side payment-pool store, delegate lanes and lane salt
    └── peers/                 # Per-node peer knowledge base (identity + stats), one JSON file per node
```

A sponsored client reads nothing under `~/.decdn/`. The application names its data dir,
which holds `delegate.json`, `buyer-pools.redb` and `peers/`. One data dir is for one
publisher, because a capability pays from one pool. One client at a time opens it.

The client data dir defaults away from `~/.decdn/` so a client install does not sit
on top of a node's. A daemon keeps its own buyer pools in `buyer.redb` under its
data dir. The two files share one table format and nothing else: they hold different
pools, and a daemon holds an exclusive lock on its file for its lifetime. The
client file also holds the salt that the lane key of the data dir derives from
(see [Ethereum Key](#ethereum-key-secp256k1)). A client
that signs under a capability on a pool another owner funds owns no pool row. Its
`buyer-pools.redb` keeps its lanes in a separate delegate-lane table. The table key
of a lane is the chain id, the `PaymentPool` address, the pool id, the signer
address and the provider. A later fetch resumes the lane from this record. The
running-low signal counts the recorded amount as earlier spend of the signer
([ADR 039 § Client SDK funding
signal](039-multi-source-parallel-fetch.md#client-sdk-funding-signal)). `decdn pool`
reads and writes `buyer-pools.redb`. A `decdn pool` command whose data dir holds any
of the daemon's stores (`decdn_common::data_dir::DAEMON_STORE_FILES` — `buyer.redb`,
`lanes.redb`, `settle.redb`) is pointed at a node: it reports the
node's pools through the admin RPC (`admin_v1_pools`) and refuses to escrow into a
store the node never reads. The daemon holds its lock only while it runs, so with the
daemon stopped `decdn pool list` reads `buyer.redb` directly and marks the listing as
a disk read. It never falls back to the client's file, because that file holds
different pools. The whole set marks the dir, not `buyer.redb` alone,
because that is the file a reset loses — and the window where it is missing is when
an operator is most likely to reach for `decdn pool`.

`decdn get` applies a weaker rule to the same dirs. A human
who buys content on a node host is a separate client, so an explicit `--data-dir`
that names a node's dir is accepted. An implicit one is not: `identity.data_dir` in
the config file resolves to the node's dir with nothing on the command line, and the
keystore defaults to that dir too, so the client pool opens under the node's own
operator address. The daemon then reports that deposit as stranded, and after a store
reset it can adopt the pool and sign a second voucher series on one lane. These two
commands therefore refuse a node's data dir unless the command line names it.

Default configuration:

A client and a node share one schema (`decdn_common::config::FileConfig`), and `deny_unknown_fields`
rejects only unknown keys, not node-only sections a client leaves unused. So a client needs no config
of its own: `decdn config init --chain <name>` writes a ready-to-run file — chain ids, RPC endpoints,
and contract addresses baked in from the shipped deployment manifest — and a client uses the same
file the node does, ignoring `[cache]` and `[payment]`. `decdn get` also reads every one
of these values as a flag, so a client can run with no config file at all. The client-relevant shape,
in current schema terms:

- `[identity]` — `data_dir` (holds the buyer payment-pool store and, by default, the ETH
  keystore) and an optional ISO 3166-1 alpha-2 `region`.
- `[blockchain]` — `eth_keystore`, the governance-chain set, and the payment chains. The
  governance-chain set is the table's own keys: `rpc_url`, `chain_id` and `operator_registry_address`.
  The `OperatorRegistry` address also names the EIP-712 domain under which a client verifies the
  `StreamResponse` signature ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). Each payment chain is one `[[blockchain.payment_chains]]` entry:
  `rpc_url`, `chain_id`, and `payment_pools`, a list of one or more `PaymentPool` contract
  addresses. The config names at least one entry, and no pool appears twice. The settlement token
  is the `usdc()` of each pool, so the config does not name it. A client reads the registry from
  the governance chain and pays on a payment chain ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).
  A client with pools on several payment chains lists one entry for each. For each
  candidate node it picks a `PaymentPool` contract that is in its own list and in the
  `payment_pools` hint of the node's answer, and it sets that contract as `payment_pool` in the
  `StreamRequest` ([ADR 005 § Payment pool routing](005-protocol.md#payment-pool-routing)). Its
  discovery opens name a pool on its most preferred contract, and every answer, a refusal
  included, carries the hint. It prefers a contract
  where it already holds a pool, and it gives a node with no hint the first contract in its list.
  A node that refuses the contract lists its accepted contracts in the refusal, and the client
  retries that node once on a listed contract in its own list. A fetch pays through one contract
  per pass, so the nodes routed to another contract are paid in that contract's pass. A bundle
  pull runs the same passes, and a pass does not fetch a file again that an earlier pass
  completed. A delegated client pays only through the contract of its capability's pool. The
  EIP-712 domain of a capability binds one contract. Under the domain of that contract only, the
  owner signature recovers to the on-chain owner of the pool. The gateway and `decdn get
  --capability` check the signature against each contract in the list and keep the first
  contract where it matches. A capability that matches no contract in the list is refused.
  The RPC URLs and keystore live here, **not** under `[network]`/`[keys]`.
- `[client]` — an optional `region_allowlist` list of regions. When set, it restricts discovery opens
  to nodes whose `region_hint` matches; empty or absent means no filter. A bundle pull
  applies it to each entry's candidate sample, with the same widening rule as a single fetch.

The voucher byte-accounting granularity is a fixed protocol constant that every client and node
reads directly ([ADR 003 § Key parameters](003-payments.md#adr-003-payment-model)), so a client has
nothing to configure for it — which is why a client leaves the `[payment]` section unset.

The Ed25519 node key and the peer store have no config keys of their own: both live inside
the resolved data dir (see the tree above), so they move with `--data-dir` / `[identity] data_dir`.

**Registry refresh (not yet implemented).** The bootstrap step-8 periodic registry refresh has no
code behind it: `decdn get` is one-shot today and re-reads the registry per invocation. When
implemented it will be a client knob (a `registry_refresh_secs`-style ~10-minute cadence); it is
recorded here as intended design, not a live config key.

## Consequences

### Positive

- Consolidates client behavior scattered across ADRs 001, 003, 005, and 008 into a single canonical specification
- Establishes an explicit trust boundary, making security assumptions auditable
- Key management is simple (a file-based EOA keystore); a high-value client splits custody by delegating a hot EOA voucher signer from a cold owner, with no account-abstraction machinery ([ADR 003 § PaymentPool](003-payments.md#paymentpool), [ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support))
- Bootstrap procedure is fully specified end-to-end, unblocking PoC implementation

### Negative

- File-based key storage in PoC is not suitable for production (acceptable for testnet with test funds)
- Hardware wallet voucher signing is confirmed infeasible — the hot signer is a software EOA, delegated from a cold owner for custody ([ADR 003 § PaymentPool](003-payments.md#paymentpool))

## Multi-Source Download

Splitting a large blob across multiple nodes and fetching byte ranges in parallel is specified in [ADR 039](039-multi-source-parallel-fetch.md#adr-039-multi-source-parallel-fetch-scheduling-on-cdnclientv1). Every fetch runs one acquire loop. A blob with one holder gets a lane set of size one.

## Download Resume

A blob `decdn get` interrupted by a crash, kill, or network drop resumes from the partial output file already on disk: the client re-hashes the bytes it has, discards any trailing unverified remainder, and continues the fetch from the last BLAKE3-verified offset via `StreamRequest{byte_offset}`. If the client's pool is still open on-chain, it reuses it — the same deposit backs the resumed fetch; only if the pool is closing or closed does the client open a new one.
