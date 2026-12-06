# Appendix: Operator Key Rotation Runbook

> **Appendix, not a core protocol ADR.** It sequences operator actions against the API surface defined elsewhere; it does not redefine any mechanism. Protocol semantics: [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh), [ADR 003](003-payments.md#adr-003-payment-model), [ADR 019](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow), [ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support).

## Context

A node operator routinely holds two keys:

| Key | Curve / scheme | Purpose | Where it lives |
|-----|----------------|---------|----------------|
| **iroh node-key** | Ed25519 | Wire identity (`NodeId`); authenticates the iroh QUIC handshake ([ADR 005](005-protocol.md#adr-005-wire-protocol)). `StreamResponse` body attribution is `operator_sig` — see [ADR 005 § Signer binding](005-protocol.md#signer-binding). | iroh keystore on the signing host |
| **Ethereum signing key** | secp256k1 | On-chain identity for the TOKEN deposit, pool ops, voucher receipt. Sends the binding transactions as `msg.sender` ([ADR 003 § NodeId-to-Ethereum Binding](003-payments.md#nodeid-to-ethereum-binding)) **and** signs `operator_sig` on every `StreamResponse` ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). | EVM keystore (EOA) — the default and the only form requesters can verify off-chain — **or** a Safe owner key, if the operator chose a Safe (cold paths only; see [§ EOA → Safe migration (one-time, optional)](#eoa--safe-migration-one-time-optional)) |

A node whose serving identity is a smart account — a Safe custodying funds while a hot key signs `operator_sig` — is unimplemented ([ADR 024 § Unimplemented — Operator Custody While Serving](024-account-abstraction.md#unimplemented--operator-custody-while-serving)). There is no third operator key and no procedure to rotate one.

Rotation reasons: (1) **compromise** — suspected leak, revoke **today**; (2) **scheduled hygiene** — routine annual, no time pressure; (3) **hardware migration** — host replacement, HSM enrolment, or EOA → Safe on the cold paths.

The path differs by key and account type.

## Decision tree

```
                  ┌─────────────────────────────┐
                  │ Which key needs rotation?   │
                  └──────────────┬──────────────┘
            ┌───────────────────┴───────────────────┐
            ▼                                       ▼
   ┌──────────────────┐                    ┌──────────────────┐
   │ iroh node-key    │                    │ Ethereum signing │
   │ (Ed25519)        │                    │ key (secp256k1)  │
   └─────────┬────────┘                    └────────┬─────────┘
             │                                      │
             ▼                                      ▼
        § iroh node-key rotation only procedure       Account / goal?
                                                    │
                           ┌────────────────────────┼────────────────────────┐
                           ▼                        ▼                        ▼
                     EOA staying EOA          EOA → Safe (one-time)     Already on Safe
              § EOA → EOA migration (PoC default)   § EOA → Safe migration (one-time, optional)   § Safe owner rotation (optional)
```

Each path is one on-chain transaction. If both keys must rotate, run the two paths one after the other. See [§ Rotating both the iroh and Ethereum keys](#rotating-both-the-iroh-and-ethereum-keys).

## iroh node-key rotation only

**API used:** `OperatorRegistry.bindNodeId(newNodeId, ed25519Signature)` ([ADR 003 § NodeId-to-Ethereum Binding](003-payments.md#nodeid-to-ethereum-binding)).

`bindNodeId` is rebind-only. It deletes the old `nodeId → ethAddress` mapping and writes the new one in one transaction. The Ethereum address does not change. The registry records the current epoch as the new bind epoch and emits `NodeIdBound(ethAddress, nodeId, boundEpoch)` ([ADR 042 § NodeId bind epoch](042-participation-and-capacity-burn.md#nodeid-bind-epoch)).

### What carries over

| Survives rotation | Reason |
|-------------------|--------|
| TOKEN deposit | Keyed by Ethereum address ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)) |
| Participation run and tenure | `bindNodeId` does not touch the run, so `participatingSince` and the `age_ramp` stay ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)) |
| Declared capacity and floor | Keyed by Ethereum address ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)) |
| Open lanes paying this node (inbound from clients) | Vouchers name the node's Ethereum `provider` address, unchanged by an iroh-key rotation; the pool id `keccak256(owner, poolNonce)` and the redemption lane are unaffected ([ADR 003](003-payments.md#adr-003-payment-model)) |

### What does not carry over

| Resets on rotation | Impact |
|--------------------|--------|
| NodeId bind epoch | Moves to the current epoch. A node whose own admission policy waits on a newly bound NodeId admits the new NodeId to its routing table later ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)) |
| Reputation observations | Each peer scores this operator locally, keyed on the observed NodeId ([ADR 008](008-reputation.md#adr-008-reputation-system)); a new NodeId starts at the default 0.5 neutral score |
| Local DHT routing-table position | New NodeId reseeds the Kademlia bucket structure ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)) |
| TLS session tickets cached by clients | Resumption is keyed on the endpoint id, so rotation invalidates every cached ticket. No round trip is lost — every connection already completes a full handshake ([ADR 005 § Connection Management](005-protocol.md#connection-management)) — clients merely re-pay certificate verification until they re-cache; negligible |

### Procedure

`decdn node rotate-key --key iroh` performs steps 1, 4, 5, and 6 as one command. It generates the key, builds the ownership signature, submits `bindNodeId`, and installs the new key. It does the steps in that order on purpose: it replaces `node.secret` only after the transaction confirms and emits `NodeIdBound`. A failed transaction therefore leaves the old key in place. The reverse order can leave the node with a key that no binding names, and peers drop every answer such a node signs.

The command does not drain, stop, or restart the node. The iroh key is not hot-reloadable, and the command must also work when the daemon is down. Do steps 2, 3, 7, and 8 yourself.

Use `--dry-run` to print the signature and its nonce. A dry run writes no file and sends no transaction. It also creates no directory. The node id it prints belongs to a key that the dry run discards. Do not record that id as the next identity of the node. The receipt marks it `preview_key=true`. With `--bind-existing` the printed id is the key already at `node.secret`, and the receipt marks `preview_key=false`.

The printed signature is not usable by another person. The ed25519 proof puts `msg.sender` in its preimage. A different submitter is a different `msg.sender`, so the proof fails and `bindNodeId` reverts `InvalidEd25519Signature`.

Use `--bind-existing` to bind the key that is already at `node.secret`. This repairs a node whose key was replaced by hand. It is also the rollback lever in [§ Failure modes and rollback](#failure-modes-and-rollback).

1. **Generate** a new iroh ed25519 key offline on the signing host. Keep the old keystore until rotation completes.
2. **Drain** the node — refuse new inbound connections, let existing streams complete (`decdn node drain`, surfaced via `admin_v1_drain` in [`appendix-local-admin-http.md`](appendix-local-admin-http.md#appendix-local-admin-http-surface)). Confirm:
   - `decdn_streams_active{direction="inbound"} == 0`

   The gauge counts unpaid discovery opens too. Rotating before it reaches zero ends the open streams of requesters that were about to pay on them — an availability/reputation ding with those requesters. See [ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams).
3. **Stop** the node process.
4. **Build the signature `bindNodeId` requires.** It is the ed25519 ownership proof, signed with the **new** iroh ed25519 private key, proving control of the NodeId being bound — `ed25519Signature = ed25519_sign(newIrohKey, keccak256(abi.encodePacked(newNodeId, ethAddress, block.chainid, registrationNonce[newNodeId])))` (see [ADR 003 § NodeId Ownership Verification](003-payments.md#nodeid-ownership-verification) for the exact preimage). Signing over `newNodeId` alone builds the wrong digest and reverts with `InvalidEd25519Signature`. The `ethAddress` in the preimage is the `msg.sender` of the submit in step 5.
5. **Submit** `OperatorRegistry.bindNodeId(newNodeId, ed25519Signature)`. The transaction must originate from the same Ethereum address that owns the existing binding. Wait one block confirmation and verify the `NodeIdBound` event.
6. **Update** the node config to point at the new keystore; replace the iroh keystore file at the configured path.
7. **Restart** the node, confirm:
   - `admin_v1_health` answers, with `registry_active` true
   - `decdn_node_uptime_seconds` advancing
   - Peers reach the node at the new NodeId once their registry view reflects the `NodeIdBound` event
8. **Un-drain** — accept inbound connections again.
9. **Archive** the old iroh keystore offline. Retention is forensic-only: no protocol flow reads the old iroh key after `bindNodeId`. Holding it is harmless.

### Failure modes

| Symptom | Likely cause | Recovery |
|---------|--------------|----------|
| `bindNodeId` reverts `"NodeId bound to another address"` | A separate operator already registered `newNodeId` | Generate a different keypair and retry. The ed25519 ownership proof prevents squatting, but a pre-existing binding by a different *legitimate* owner is a hard collision. |
| `bindNodeId` reverts `InvalidEd25519Signature` | `registrationNonce[newNodeId]` advanced or the ownership digest mis-built | Re-read the on-chain nonce, re-sign, resubmit |
| Requesters report open streams cut at the rotation | Inbound streams not drained before stop | Availability/reputation ding only — the requesters go to other nodes. Wait for `decdn_streams_active{direction="inbound"} == 0` before the stop next rotation |

## Ethereum signing-key rotation only

Account-type-dependent. **Identify the account** before starting:

```bash
cast code <addr>      # EOA → returns 0x ; Safe → returns deployed proxy code
```

### EOA → EOA migration (PoC default)

**API used:** `OperatorRegistry.migrate(newAddress, acceptance)` ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)).

One transaction moves the whole on-chain identity to a new address: the registration, the NodeId, the TOKEN deposit, the declared capacity, the floor and the NodeId bind epoch. Origin seats follow at a prune (below). The old address sends it. `acceptance` is the new key's EIP-191 signature over `migrationDigest(old, new)`, which commits to the chain, the registry, both addresses and the current operator terms hash. The signature therefore also accepts the current terms.

`decdn node rotate-key --key eth --new-keystore <PATH>` builds and sends the call. The new keystore signs the acceptance, and the current keystore sends the transaction. Both keystores unlock from the same password source. `--accept-terms` accepts the terms in a headless run. Before it asks for confirmation, the command checks that the old address is registered and that the new address never registered, holds no NodeId, and did not migrate before. A deposit the new address already holds joins the moved deposit. After the migration, the command sends `OriginAssignment.pruneInactiveOrigin(namespaceId, old)` for each namespace that seats the old address as an origin. The contract moves each seat to the new address. The command needs an `OriginAssignment` address for this step: `--origin-assignment-address` or `blockchain.origin_assignment_address`. Without one, it moves no seat and prints a warning. A re-run after a landed migration reports `phase=complete`, sends no `migrate`, and moves any seat that is left.

What follows from the call:

- **The NodeId stays.** The node key on disk keeps serving under the same wire identity. Reputation observations keyed on the NodeId stay.
- **Tenure restarts.** A run in progress carries over, but `participatingSince` moves to the current epoch, so the `age_ramp` rebuilds from zero ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)).
- **Capacity starts next epoch.** The new address holds no capacity in the epoch of the move, so its sweeps credit no vote weight in that epoch. The old address never participates again, so a share swept for it after the move credits no vote weight ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)).
- **The old address is barred.** `migratedTo(old)` records the new address. The old address can never register, be funded, declare, bind or reclaim a NodeId, or migrate again.
- **Origin seats move on a prune.** Until the prune, consumers drop the old address, so the node is no origin for the namespace. Consumers see the move at their next seat read. The command finds seats through `getOrigins`, which is empty while a namespace is suspended, so it skips that seat. Re-run the command after the suspension ends, or let any caller send the prune. A prune during the suspension also moves the seat ([ADR 011 § Contract: OriginAssignment](011-content-takedown.md#contract-originassignment)).
- **Pause.** `migrate` is pause-gated. During a pause, wait for the unpause.

Procedure:

1. **Drain** and **stop** the node (same as [§ iroh node-key rotation only](#iroh-node-key-rotation-only) steps 2–3).
2. **Redeem** every outstanding voucher the node holds as a provider from the old address. Each `(signer, provider)` lane is redeemed provider-only and immediately, with no dispute window on the payee side ([ADR 003 § Redemption and Close](003-payments.md#redemption-and-close)), so nothing blocks rotation on the inbound side once the lanes are cashed. Watch `decdn_lanes_open`. Its own outbound pools are handled in step 5. Sweep the redeemed share with `decdn node sweep` and receive it on the governance chain with `decdn node receive-sweeps` before step 4, so its bytes credit vote weight while the old address still participates.
3. **Generate** the new EOA keystore. Give the new address a small ETH float for its later transactions. It needs no TOKEN: the deposit moves with the call.
4. **Migrate** with `decdn node rotate-key --key eth --new-keystore <PATH>`. Wait one block confirmation and verify the `Migrated` and `NodeIdBound` events. The receipt lists each namespace that seated the old address under `seats`, with the `state` of its prune: `confirmed`, `gone` (another caller moved or removed the seat first), or a failure state. An `OriginMigrated` event confirms each move. If a prune shows `in_flight` or `maybe_broadcast`, check its transaction before you re-run.
5. **Keep the old EVM keystore reachable until every outbound pool whose vouchers it signs is fully redeemed by its upstreams, closed, and reclaimed — or has expired.** On the buying leg (cache-miss pulls upstream) the old key is the capability-authorized `signer` those pools' vouchers are signed by ([ADR 003 § PaymentPool](003-payments.md#paymentpool)), so it remains the key you need to sign a further voucher; if the old address is also the pool `owner`, it is the key that calls `closePool` and `reclaim`. The retention obligation is scoped to exactly those pools: a pool whose signer is a different key needs nothing from this keystore, and a lane where this node is the provider (payee) needs no signing at all — you only redeem. A pool does not expire, so this retention lasts until the old-key pools are closed and reclaimed; the tail is bounded per signer by the capability `expiry` (after which its vouchers are unredeemable per [ADR 003](003-payments.md#adr-003-payment-model)). An operator rotating on a schedule shortens the tail by issuing capabilities from the new key on every pool it opens from the changeover onward, leaving only the pre-rotation pools holding the old keystore open.
6. **Restart** the node with config pointing at the new EVM keystore. Confirm `admin_v1_health` answers with `registry_active` true. `decdn_pool_deposit_usdc` reads zero until the rotated key is paid on a pool.
7. **Un-drain** the node.
8. **Re-open outbound pools** from the new address as needed for cache-miss pulls. Pools do not carry over.

**Real cost:** the operator's `age_ramp` restarts at the current epoch and rebuilds to full weight at 6 months ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)). Bytes swept after the move credit no vote weight until the next epoch, and a share swept for the old address credits none. Downtime lasts from the drain to the restart.

> **Note.** Rotating a Safe *owner* key keeps tenure, because the on-chain address never changes. An operator who expects to rotate more than once may prefer to hold the on-chain identity in a Safe ([§ EOA → Safe migration (one-time, optional)](#eoa--safe-migration-one-time-optional)) and accept the `operator_sig` constraint documented there. The default is a plain EOA keystore; deCDN neither recommends the migration nor tools it ([ADR 024 § Wallet Support — EOA Default, Safe Supported](024-account-abstraction.md#wallet-support--eoa-default-safe-supported)).

### EOA → Safe migration (one-time, optional)

`SignatureChecker` is wired across every contract per [ADR 024 § Universal `SignatureChecker` in All Contracts](024-account-abstraction.md#universal-signaturechecker-in-all-contracts), so a Safe is a drop-in EOA replacement. The migration is one `migrate(safeAddress, acceptance)` call from the EOA, performed once. `acceptance` is the Safe's ERC-1271 signature over `migrationDigest(eoa, safe)`, built with the Safe's own tooling: the CLI signs acceptances with a keystore only. The result is a stable on-chain identity for all later rotations.

After migration, the Safe holds the deposit and executes `fund` / `withdraw` / `openPool` / `closePool` / `topUp`. The Safe's owner key rotates thereafter ([§ Safe owner rotation (optional)](#safe-owner-rotation-optional)).

> **Constraint — off-chain `operator_sig`.** A Safe-addressed operator's `StreamResponse` `operator_sig` is verified **off-chain** by the requester, on a discovery open and on a paid stream alike, which recovers the signer from the 65-byte signature and compares it against the registered address. A Safe owner-key signature recovers to the owner, not to the Safe, so the requester rejects the response, and a Safe-addressed node is neither discovered nor paid. A Safe is therefore usable for the **cold** paths (fund, register, pool open/close, withdraw) but not as the address a node serves traffic under. Serving from a Safe while a hot key signs `operator_sig` is unimplemented, and the ERC-1271 route that looks obvious is unsound for the response signature ([ADR 024 § Unimplemented — Operator Custody While Serving](024-account-abstraction.md#unimplemented--operator-custody-while-serving)). Keep the serving identity on an EOA.

### Safe owner rotation (optional)

The cheap path — the on-chain Safe address does not change. It applies to an operator who moved the on-chain identity to a Safe for cold-path custody ([§ EOA → Safe migration (one-time, optional)](#eoa--safe-migration-one-time-optional)); the Safe still cannot serve traffic (constraint above).

Replace an owner via `Safe.swapOwner(prevOwner, oldOwner, newOwner)` (1-of-1), or a standard owner swap via the multisig owners (2-of-3). The Safe address is unchanged; the deposit, pools, the participation run and `age_ramp` progress all carry over. No iroh-side action needed, and no protocol-level action needed.

## Rotating both the iroh and Ethereum keys

Rotate **iroh first**, then Ethereum, inside one drain:

1. Run [§ iroh node-key rotation only](#iroh-node-key-rotation-only) to completion. `bindNodeId` finality is one block confirmation plus the `NodeIdBound` event. Nothing on this path touches the deposit.
2. Run [§ EOA → EOA migration (PoC default)](#eoa--eoa-migration-poc-default), [§ EOA → Safe migration (one-time, optional)](#eoa--safe-migration-one-time-optional), or [§ Safe owner rotation (optional)](#safe-owner-rotation-optional) per the account-type goal. `migrate` carries the NodeId that step 1 bound.

This order sends `bindNodeId` from the old address, while it still holds the registration. The reverse order also works: after `migrate`, the new address sends `bindNodeId`.

Exception: **emergency compromise of the Ethereum key.** Run [§ Ethereum signing-key rotation only](#ethereum-signing-key-rotation-only) immediately, skip [§ iroh node-key rotation only](#iroh-node-key-rotation-only) unless the iroh key is also suspected. The on-chain identity is the higher-value target — protect it first.

## Failure modes and rollback

| Scenario | Detection | Rollback |
|----------|-----------|----------|
| `bindNodeId` succeeded but node won't restart | `decdn_node_uptime_seconds` reset, `admin_v1_health` unreachable | Restore the old keystore from its `node.secret.bak.<ts>` archive, then run `decdn node rotate-key --key iroh --bind-existing` to bind it again from the same Ethereum key. Restart |
| `bindNodeId` was sent, but the command could not confirm the binding moved (no receipt read within the 3-minute bound, an unreadable receipt, or a receipt with no decodable `NodeIdBound`) | The command exits non-zero and reports `parked_key=<path>`; `submitted=unknown` means the transaction may still be in the mempool | The new key is preserved at `node.secret.pending.<node_id>` and is NOT installed. Check the transaction. If it confirmed, move that file over `node.secret` — the rotation is then complete and needs no second transaction. If it did not, delete the file and re-run. The error names which of the two is more likely: an ABI-drift diagnosis means the binding probably DID move |
| Node key replaced with no on-chain rebinding | `decdn node health` reports `binding=mismatch`, and the daemon logs a WARN at start. Peers resolve the node's operator through the binding, so they drop every answer it signs | Bind the key on disk with `decdn node rotate-key --key iroh --bind-existing`, or restore the key the binding names. Restart, then confirm `binding=bound` |
| `migrate` reverts `MigrationTargetUsed` | The new address registered, holds a NodeId, or migrated before | Generate a fresh keystore and re-run. A used address can never be a target |
| `migrate` reverts `InvalidAcceptance` | The acceptance was signed by a different key, or over a stale digest (the terms hash changed between signing and sending) | Re-run the command. It signs a fresh digest with the new keystore |
| Migration sent, but the command did not confirm it | The command exits non-zero | Check the transaction, then re-run the command. It reads the chain: a landed migration reports `phase=complete`, otherwise it sends again |
| [§ EOA → EOA migration (PoC default)](#eoa--eoa-migration-poc-default) step 5: latent voucher submitted by a counterparty | `closePool` event against the old address after the migration | Old keystore must be reachable; `closePool` runs against the old address regardless of registration state |

## What this runbook does not cover

- **Client-side iroh-key rotation.** See [ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model), inline "Key rotation": open client pools and their client→node lanes survive client iroh-key rotation (neither key contains a NodeId), mirroring the operator-side carry-over in [§ iroh node-key rotation only](#iroh-node-key-rotation-only).
- **Hot-signing alternatives.** Hardware-wallet and HSM-backed voucher signing are infeasible per [ADR 012 § Consequences](012-client.md#consequences) — 2–5s confirmation latencies cannot keep pace with stream-open, rollover, and close signatures, nor with the per-response `operator_sig`. On the buyer side the pool already authorizes capped, expiring signers off-chain by owner-signed capability ([ADR 003 § PaymentPool](003-payments.md#paymentpool)), which covers delegation without new contract surface and, unlike an immutable pin, carries native revocation via `expiry`. On the operator side, separating a hot serving key from Safe-custodied funds is unimplemented; the shape a future design would take is an EOA delegation mirroring that same capability, not an ERC-1271 session key ([ADR 024 § Unimplemented — Operator Custody While Serving](024-account-abstraction.md#unimplemented--operator-custody-while-serving)).
- **Compromised-key incident response.** This runbook describes mechanics. If a key is *believed compromised*, the operator should also: alert peer operators out-of-band and rotate before any further wire-level signature under the compromised key. There is no protocol-funded incident reserve ([ADR 026 § Incident recourse](026-tokenomics.md#incident-recourse-no-standing-reserve)).

## Cross-ADR Impact

- [ADR 001 — On-chain registry, `registerNode`, NodeId ownership verification](001-network.md#adr-001-network-topology-and-peer-mesh)
- [ADR 003 — `bindNodeId` rebinding, `nodeIdToAddress`](003-payments.md#nodeid-to-ethereum-binding)
- [ADR 005 — Unpaid streams (drain prerequisite)](005-protocol.md#unpaid-streams)
- [ADR 008 — Local per-peer reputation](008-reputation.md#adr-008-reputation-system)
- [ADR 012 — Client iroh-key rotation analogue](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)
- [ADR 019 — `registerNode`, `deregisterNode`, re-onboarding flow](019-node-onboarding.md#adr-019-node-onboarding-and-bootstrapping-flow)
- [ADR 042: `migrate`, the deposit, tenure and the NodeId bind epoch](042-participation-and-capacity-burn.md#migrate)
- [ADR 011 — `pruneInactiveOrigin` moves a migrated operator's origin seat](011-content-takedown.md#contract-originassignment)
- [ADR 024 — `SignatureChecker` on-chain, EOA recovery off-chain, and the unimplemented operator-custody residual](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support)
- [`appendix-local-admin-http.md` — `admin_v1_drain` invocation](appendix-local-admin-http.md#appendix-local-admin-http-surface)
