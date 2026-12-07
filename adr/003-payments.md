# ADR 003: Payment Model

**Date:** 2026-03-28
**Status:** Draft

## Context

Nodes deliver bytes and need to be paid for it. The payment mechanism must work at per-MB granularity without an on-chain transaction per delivery, and must give delivering nodes immediate protection against non-payment.

Three constraints shape the design:

1. On-chain transactions cost far more than one MB of delivery. Settlement must amortize across a whole payment relationship, never one transaction per MB.
2. One payer serves many nodes, and one payer may fund many independent signers (per-device or per-user keys). A model that needs one channel per `(payer, node)` pair — with one voucher signer per channel — makes the channel count the product of payers and nodes. A payer with many signers across many nodes then faces an impractical number of on-chain opens and locked deposits.
3. Node operators have real infrastructure costs (VPS, bandwidth, backend storage). Revenue denominated in a volatile governance token creates unacceptable P&L risk: a 10× price drop turns a profitable operator into a loss.

## Decision

Payments use **off-chain vouchers backed by a shared on-chain pool, denominated in the payment token** — **USDC**, fixed at contract deployment (immutable constructor argument, 6 decimals). The text says "the payment token" for the pool-deposit / voucher / settlement currency and names USDC only where a USDC-specific property is load-bearing (decimals, Circle counterparty risk, on-chain identifiers, swap pairs, dollar-denominated constants).

One funded **pool** backs payments from **many independent capped signers** to **many nodes**. A pool is one deposit in the `PaymentPool` contract, opened once by its owner and reused. The pool replaces the per-pair channel: the owner opens a single pool and pays every node from it, and never opens a channel per node or per client.

The model uses two signed objects and an on-chain sharded register.

- **Capability** — signed off-chain by the pool owner over `{ signer, spending_cap, pool_id, expiry }`. It authorizes `signer` to spend up to `spending_cap` from `pool_id` until `expiry`. It is **node-agnostic**: one capability is valid at every node.
- **Voucher** — signed by the authorized `signer` over `{ pool_id, signer, provider, amount, bytes_delivered, chain_root, chunk_price }`. It is **node-addressed**: it names the payee `provider`. `provider` is mandatory because `pool_id` does not encode the payee; without it the contract could not attribute a payment or keep independent per-node ordering, and one node could redeem a voucher meant for another. `amount` is the cumulative settlement anchor. `chain_root` heads an optional hash chain that advances that anchor between signatures, and a `chain_root` of zero seals the voucher at exactly `amount` (see [Hash-chain metering (PayWord)](#hash-chain-metering-payword)). `chunk_price` is signed so the *claim arithmetic* is fixed at signing time. The pool applies no byte clamp at redemption. `deliveryFloor` is a governance-chain `FeeRouter` parameter. It prices the vote credit that the `FeeRouter` grants for each eligible swept share or direct deposit ([Rate-floor enforcement](#rate-floor-enforcement)).

The mechanism operates at two tiers, both on the same pool primitive:

- **Client → node**: a client opens a pool and issues capped capabilities to one or more signers (its own key, or per-device or per-session keys it delegates). Each signer streams cumulative vouchers to the nodes it fetches from, and a node redeems its own vouchers on-chain.
- **Node → node**: when a node pulls content from another node (typically an origin-backed node), it pays from its own pool via the same voucher mechanism. The origin-backed node is paid wholesale; the pulling node recoups this by serving multiple clients from its cache at a markup.

One exception applies to both tiers. A node quotes zero to the peers in its `payment.free_peers` list: the operator's own nodes and gateways. A zero quote needs no pool, no voucher, no credit window and no redemption. Zero-quoted bytes earn no vote weight. See [ADR 005 § Quote rules](005-protocol.md#quote-rules).

A node redeems a voucher on-chain at any time while the pool is open — redeeming a signed, monotone claim needs no dispute window (see [Redemption and Close](#redemption-and-close)). The owner closes the pool to reclaim the unspent remainder. A redemption grace window (`disputeWindow`, a per-deployment immutable, 48 hours in the reference deployment) lets each node redeem outstanding vouchers before the owner reclaims. Reclaim returns the deposit minus the total redeemed across all lanes.

**Chain-agnostic.** The pool makes opens rare and moves them off the client's fetch path, so a pool open is not latency- or throughput-critical. The payment model therefore assumes no specific chain and does not require fast or cheap opens. A payment chain is any chain that meets the admission rule in [Appendix: Governance Chain and Payment Chain Admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission). A payment chain holds `PaymentPool` and USDC only. It holds no TOKEN, reads no participation state, and has no governance. Each redemption pays the operator on the payment chain. The protocol share and the operator's served bytes leave by sweep to the governance chain. See [ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers).

Key parameters:

- Payment quantum: `chunk_bytes` = 1 MiB delivered per meter tick, a fixed constant every signer and node reads directly — no negotiation, no wire field (see [Chunk Cadence](#chunk-cadence)). A tick is a released hash-chain preimage, not a signature: one signed voucher opens a 255-chunk chain and a second closes it, so signatures are O(1) per transfer rather than one per interval
- Minimum deposit: none on-chain beyond non-zero. Deposit sizing is node-informed policy, not a contract floor (see [Deposit Economics](#deposit-economics))
- Fee routing: each redemption pays the operator `operatorBps` (90% in the reference deployment) in the same transaction. The remainder is the service fee. It accrues in the pool, and a sweep sends it to the governance-chain `FeeRouter`, which pays all of it to the fee recipient in the same call ([ADR 026 § Fee split](026-tokenomics.md#fee-split)). See [FeeRouter Integration](#feerouter-integration).
- The payment contract has no fee-discount mechanic. An operator's TOKEN pays only for participation ([ADR 042](042-participation-and-capacity-burn.md#the-burn)).

### Capability delegation

The pool owner authorizes each voucher signer with a **capability**. The capability is a signed object over `{ signer, spending_cap, pool_id, expiry }`. The pool owner signs it, or an issuer of the pool signs it. It lets `signer` spend up to `spending_cap` from `pool_id` until `expiry`. It names no node, so one capability is valid at every node.

The owner issues one capability for each key it authorizes. That key is the owner's own key, a per-device key, or a per-session key. Each signer draws against its own `spending_cap`. The sum of the caps can exceed the deposit, so one signer draws heavily while another draws nothing (see [Deposit Economics](#deposit-economics)).

Delegation bounds the damage a compromised key does. The `spending_cap` bounds what that key authorizes. The `expiry` retires the key. The owner keeps sole control of `closePool` and `reclaim`, and the refund always goes to the owner.

**Issuers.** The owner can name other keys that sign capabilities for a pool. Capabilities are signed for each user download, so they need a hot key. An issuer is that hot key, and the owner key can stay cold. The owner calls `setIssuer(poolId, issuer)` to make a key an issuer. An issuer signs capabilities and does nothing else. It cannot close the pool, reclaim it, or receive a refund. An issuer is a fully trusted party. It can authorize spend up to the pool balance, and the contract has no per-issuer limit. The pool deposit bounds what an issuer can spend. An owner that wants a tighter bound keeps the pool small and tops it up often.

The owner calls `revokeIssuer(poolId, issuer)` to revoke an issuer. Revocation sets `issuerValidUntil[poolId][issuer]` to the current time plus `disputeWindow`. Until that time, a capability that the issuer signed stays registrable. This is the window that `closePool` gives nodes, for the same reason: a node that served against the capability before the revocation can still redeem it. To rotate a key, the owner sets the new issuer and then revokes the old one. Both keys sign until the old key's deadline, so the contract keeps issuers in a mapping, not in one slot.

A smart-account owner, for example a Safe, calls `setIssuer` once as an ordinary transaction. It then delegates signing to an EOA or a KMS key. Every owner action (`openPool`, `setIssuer`, `revokeIssuer`, `closePool`) checks `msg.sender`, so a Safe or a hardware wallet can own a pool.

**Anyone can top up an open pool.** A top-up only adds to the deposit, and `reclaim` refunds the unspent rest to the owner. So the caller can only give. A hot wallet or a script can refill a pool while the owner key stays cold.

A capability is a spending authorization, and the signer chooses the payee. A signer can pay an address it controls, so an owner grants only a cap it accepts being spent at any payee. The cap is the complete bound. A rule that the payee differ from the signer binds nothing, because a signer meets it with one new address.

A `decdn gateway` holds capabilities for keys that it keeps, and pays for the requests of other clients with them. There, the owner also states which content a capability pays for: any content, or only the content of namespaces that the owner signs into a scope. The gateway applies the scope before it pays. Nodes and the contract never see the scope ([Public HTTP Gateway § Scope](appendix-gateway.md#scope)).

Registration keeps the larger value of each field for each `(poolId, signer)`. Every capability that lands on-chain for a signer sets `cap` to the larger of the registered and the landed `cap`, and `expiry` to the later of the two. The fields merge one by one, so two capabilities that each win one field register the larger value of both. A capability that raises no field is a no-op. The owner is bound by the most generous terms it signed for a signer. An owner that wants separate budgets uses separate signers.

A node holds the terms of the capability that it was given. Its first redemption for the signer carries that capability, so the registration rises to at least those terms before any of its vouchers redeem. A node needs no read of the registration to protect its vouchers. A client that presents a narrower capability than it holds gets the narrower terms.

Three sections give the rules in full:

- [Redemption and Close](#redemption-and-close) — a redemption that carries a capability for `(poolId, signer)` registers the signer or raises its terms. The contract verifies that the owner or an issuer signed it and stores `{cap, expiry, spent}`. A node attaches its capability to its first redemption for the signer, and each later one carries the voucher alone.
- [Revocation](#revocation) — the `expiry` is the only time bound the contract applies at redemption, and it is how a signer key retires. It does not void a voucher the node already earned.
- [EIP-712 Voucher Signature](#eip-712-voucher-signature) — the `Capability` typehash, and how redemption recovers the capability against `pool.owner`.

### Deposit Economics

A pool is opened once and reused. There is no per-node, per-fetch, or per-client open, and no pool close on the client's fetch path. The on-chain footprint of a pool is one open plus occasional top-ups, independent of how many nodes it pays or how many signers it delegates. A node registers each new signer's capability once on first redemption; every later redemption for that signer is voucher-only. On-chain cost is therefore independent of client count: many clients collapse to one pool plus lazy per-`(signer, provider)` register slots for active pairs only.

**Deposit sizing is node-informed policy, not a schedule.** The pool is oversubscribable — the sum of signer caps may exceed the deposit, which is what lets one signer draw heavily while others draw nothing. Nodes keep the pool solvent by reserving a refundable minimum-remaining-deposit `M` — they stop serving before the balance reaches `M`, so the reserve covers every in-flight voucher and refunds to the owner. The owner sizes the deposit to cover expected spend plus that reserve. `M` is node policy (see [Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)); the contract enforces none of it. `openPool` enforces one floor of its own: the credited deposit must meet the governed `minDeposit` (dormant at launch — see [Minimum deposit](#minimum-deposit)). A single user opens a small pool (for example $10), authorizes the key its client derives for each data dir ([ADR 012 § Ethereum Key](012-client.md#ethereum-key-secp256k1)), and tops up when the pool is low. That capability has the widest cap and no expiry, so the deposit is the only bound. A client that fans out to many signers opens one larger pool and issues each signer a small capped capability.

**The pool opens at its full sized deposit.** There is one deposit amount: the owner escrows it in full at open, and every top-up restores the balance toward it. The pool is fully refundable — the owner reclaims the unspent remainder at close — so opening below the sized deposit and enlarging later reduces no exposure; it only risks a stream running short. A shared pool is addressed by owner and node, not by counterparty, so opening against a specific node earns nothing either: the one deposit already backs payments to every node the owner fetches from. Opening at the full deposit is therefore the only sensible policy.

**Top-up.** The owner adds funds with `topUp` when the pool balance runs low, rather than opening a second pool. `topUp` extends a pool that has been drawn down toward its sized deposit; it does not exist to graduate an intentionally under-funded open. `topUp` spends only its own transaction. A buyer that runs its pool short mid-fetch tops up and resumes at the paid frontier, so no delivered byte is skipped or paid for twice. A buyer adds funds in two places. The low-water refill runs when the buyer builds a lane on its pool. If the pool's remaining deposit is below a fifth of its sized deposit, the buyer tops the pool up toward the sized deposit. The refill reads only the buyer's own pool, so no node can start it. On a node's refusal, the buyer adds funds only through the funding recovery step below.

#### Funding recovery

A serving node refuses a stream it will not serve at the requester's current funding with `Unfunded` ([ADR 005 § Open-time refusal classes](005-protocol.md#open-time-refusal-classes)). The refusal scopes to that node for the current fetch. A buyer acts on it only when no other node serves: the candidate set is exhausted, rediscovery finds nothing new, and at least one candidate refused `Unfunded` ([ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail)). The buyer then runs a funding recovery step, if the progress rule below allows one, and makes one more pass over the `Unfunded` candidates. If no step is allowed, or the candidates still refuse `Unfunded`, the fetch ends with "funding needed".

The step depends on how the buyer is funded:

- **Self-funded pool owner.** The buyer calls `topUp` on its current pool, toward its sized deposit. The buyer also adds its overdraft. The overdraft is the amount that the buyer signed past the on-chain deposit. A node checks pool solvency against the on-chain remaining deposit ([Mid-stream re-check cadence](#pool-solvency-and-the-refundable-floor-m)). That value changes only when a node redeems, and the node reads it at intervals. So a fast stream can sign vouchers past the deposit before a check stops it. The node redeems the overdraft from the next top-up. If the top-up does not include the overdraft, the remaining deposit can stay below the node's floor `M` plus the price of one chunk. The nodes then refuse the pool again. A pool that is `Closing` or `Closed` reverts `topUp` with `PoolNotOpen`, and the buyer sees the revert in the gas estimate. The buyer then opens a new pool at its normal deposit and makes it the current pool in its local pool store. It runs the remaining work against the new pool. For a bundle, the remaining work is every item that is not complete. Lanes key on the pool, and the buyer resumes the partial data it holds, so the second pass pays only for missing bytes. The buyer does not reclaim the old pool. The final message can tell the owner that a closed pool still holds a balance to reclaim. The chain that the buyer reads can have no record of its current pool, although a node refused the pool `Unfunded` from an earlier read. `getPool` then returns a zero owner, and `topUp` reverts with `PoolNotOpen`. If no run of the fetch command opened that pool, topped it up, or read it as the buyer's own, the buyer opens a new pool in the same way. If a run did, the buyer keeps the pool, because a lagging RPC can miss a pool that opened moments before. The buyer also opens no new pool while a `topUp` of the command is unconfirmed, because that `topUp` can still mine on the pool.
- **Delegated signer.** The buyer cannot add funds. It checks its capability locally, with no chain read. If the capability is spent, expires inside the node expiry margin, or nodes refuse it while it still covers the work, the buyer waits a bounded time for its application to swap in a new credential: a new signer key and a capability for it ([Capability delegation](#capability-delegation)). A swap is the recovery step, under the same progress rule. The buyer then makes one more pass under the new key. If no swap comes in the wait, the fetch ends with a typed "funding needed: new capability" outcome that names the pool and the cause (cap spent, expired, or refused by nodes). If the capability still covers the work and nodes refuse `Unfunded`, the pool itself cannot pay. The fetch then ends with a typed "funding needed: publisher pool" outcome that names the pool, because only the pool owner can top it up. [ADR 039 § Client SDK funding signal](039-multi-source-parallel-fetch.md#client-sdk-funding-signal) defines the credential slot and the running-low signal.

**A buyer reuses its pool only while the pool is open.** A node answers a request on a `Closed` pool, or on a pool it has no on-chain record of, with `NotFound` ([ADR 005 § Open-time refusal classes](005-protocol.md#open-time-refusal-classes)). Such a fetch never reaches a recovery step. Only the owner closes a pool, but the owner key can close it from another machine, and anyone can reclaim it after its dispute window. So before the first lane of a fetch reuses the pool from the local pool store, the buyer reads the pool. If the chain shows the buyer's pool `Closing` or `Closed`, the buyer adopts or opens another pool. A failed read keeps the stored pool. A lagging RPC can miss a pool that opened moments before. So if the chain has no record of the pool, the buyer waits a few seconds and reads the pool once more. The buyer does not read again, and keeps the pool, if a run of the command opened the pool, topped it up, or read it as the buyer's own, or if a `topUp` or an escrow of the command is unconfirmed. A second read that fails or shows the pool keeps it. If the second read again shows no record, the buyer drops the stored pool and adopts or opens another pool. The drop deletes the stored row only while the row names that pool, so a pool that a concurrent run stored stays. A node buyer also drops its stored pool when its reclaim sweep reads the pool `Closed`.

**A stream that ends early leaves no delivered byte unpaid.** The node sends a frame only when the stream's credit covers it ([Credit Window](#credit-window)). A funding refusal, a lost connection, a stall, or a cancel can end the stream. The stream's unused credit stays with the node, and it does not carry to a later stream. The buyer queues the missing bytes again from its verified frontier, and the next stream pays for them. The buyer's loss is at most one credit window for each stream.

**A further step needs verified progress.** The first funding recovery step of a fetch is always allowed. A further step is allowed only after verified progress since the previous step. Verified progress means that the buyer received and BLAKE3-verified at least one new byte from any node since its last recovery step. A node cannot fake a verified byte. So a node that lies with `Unfunded`, or that sets a large private `M`, costs the buyer at most one recovery step. A long fetch that pays for real bytes and drains the pool again can recover again. On a refusal, the buyer adds funds only when no node serves at the current funding.

**`M` is each node's own choice.** A refusal on one node's floor does not move the buyer's deposit while any other node serves. A buyer that sizes its deposit by its own policy is served by every node whose `M` that deposit covers.

#### Minimum deposit

The contract stores `minDeposit`, an immutable minimum for the credited `openPool` deposit. The check reads the received balance delta, not the requested amount, so a fee-on-transfer proxy cannot open a pool below the floor. An open below the floor reverts `BelowMinDeposit(received, minDeposit)`. `topUp` is exempt: the floor prices a new pool identity, not growth of an existing pool.

The knob is a Sybil defense. The per-pool floor accumulator `M` bounds loss per pool, and an attacker escapes it by fanning out across many pools. With the floor armed, N concurrent pools lock at least `N × minDeposit` of capital. The deposit stays fully refundable at close, so the floor taxes locked capital for simultaneous pools, not a per-pool sunk cost. It does not by itself close single-pool abuse (the `M` accumulator handles that) or cross-node fan-out.

`0` keeps the knob dormant, and any non-zero deposit opens a pool. The reference value is `0`, which keeps small pools available for development and testing. A deployment that needs the Sybil floor sets a non-zero `minDeposit` at construction. Pool spam under a dormant floor is bounded by gas — each `openPool` costs gas and locks real funds refundable only to the owner.

#### Smart Account Support and Gasless Pool Opens

`PaymentPool` verifies its two signatures, the capability and the voucher, with plain `ecrecover` over a compact signature. A capability's signer is the owner or an issuer, and a voucher's signer is a capability-authorized key, so both are EOAs — see [Voucher signatures are compact, and their signers are EOAs](#voucher-signatures-are-compact-and-their-signers-are-eoas). Every owner action checks `msg.sender`, so a Safe or other smart account can own a pool and delegate capability signing to an issuer key. The encrypted EOA keystore is the documented default — see [ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support).

Because a pool is opened rarely and off the fetch path, gas-abstraction standards are optional conveniences rather than hot-path requirements:

- **ERC-2771 meta-transactions.** A relayer submits the `openPool` transaction on behalf of the owner, paying gas and recouping it from the deposit or a sponsorship fund. Requires a trusted-forwarder check on the contract.
- **ERC-4337 account abstraction.** A smart-contract wallet batches payment-token approval + pool open into one user operation, with a paymaster sponsoring gas in the payment token. Works with unmodified contracts.

Gas abstraction via ERC-2771 or ERC-4337 paymasters is targeted at production.

### Chunk Cadence

Delivery is metered in **chunks**. One chunk is `chunk_bytes` = **1 MiB (1,048,576 bytes)**, and that value is a protocol constant. No message carries it, no node advertises it, and governance does not move it.

**Why a constant.** A chunk is the unit one hash-chain tick pays for ([Hash-chain metering (PayWord)](#hash-chain-metering-payword)). Redemption converts a chain index into bytes and USDC with it. If the payer and the node held different values, one released preimage would be worth two different amounts, and the contract cannot learn which value the two sides meant. A fixed constant removes the disagreement instead of negotiating it away. A later change invalidates every voucher signed against a live chain, so it is a protocol-version change and not a knob.

**Why 1 MiB.** The payment token sets the floor. USDC has 6 decimals, so a chunk that prices below one base unit cannot be charged at all. 1 MiB prices to about ten base units at the expected market rate, and to exactly one at the governance floor. [Chunk sizing and the payability floor](#chunk-sizing-and-the-payability-floor) gives the full table.

**`chunk_price` is `rate_per_mb`.** `CHUNK_BYTES` equals `BYTES_PER_MB`, so a chunk costs what the node advertises per MB. The payer signs that price into the voucher, which fixes it for the chain that voucher opens. The chain therefore introduces no second price unit, and its payability floor is the `deliveryFloor`, the `FeeRouter` price of vote credit. No payment-chain contract enforces that floor. The node checks that each voucher pays its advertised rate ([Rate-floor enforcement](#rate-floor-enforcement)).

**The node MUST check the price it is being paid.** `chunk_price` is signed by the *payer*, and a preimage carries no price of its own — its whole value is inherited from the voucher that opened the chain. A voucher signed at the governance floor against a node quoting ten times that would meter every later chunk at a tenth of the quote, and no per-tick moment would reveal it. So on every metering voucher the node MUST require `chunk_price` to equal its own quoted `rate_per_mb`, and reject `ChunkPriceMismatch` otherwise. A node's rate is fixed for its lifecycle rather than hot-reloaded, so this is a plain equality check at accept time, not a tolerance band. A **sealed** voucher meters no chunk and MUST carry `chunk_price = 0` (see [The sealed voucher (zero-hash root)](#the-sealed-voucher-zero-hash-root)); the equality check applies only to metering vouchers.

**The cadence does not bound the payer.** A node pauses a stream when the stream's credit cannot cover the next frame. The payer's [credit window](#credit-window) bounds how far payment runs ahead, and it is payer-local policy. The chunk is the meter's resolution, not the payer's exposure limit.

### Hash-chain metering (PayWord)

**A chain is not a second payment object.** A lane has one voucher, and its cumulative `amount` is the settlement anchor. The hash chain is an optional extension that advances that anchor without another signature. Redemption resolves both with one formula:

```
claimed = amount + chain_index × chunk_price
```

At `chain_index = 0` the formula returns `amount` and walks nothing, which is the pre-PayWord voucher exactly. At `chain_index > 0` the node presents a **preimage** for the chunks it streamed past the last signature, and the contract walks at most `MAX_CHAIN_LENGTH` hashes to check it. The type and the contract need one amount and one optional chain that extends it. Nothing else.

**Mechanics.** The payer draws a random seed `s` for the lane and commits `chain_root = keccak^255(s)`, where `N = MAX_CHAIN_LENGTH = 255`. It signs that root into the voucher. To pay for chunk `k`, the payer releases `keccak^(N−k)(s)`. It releases that value ahead of the chunk, within its [credit window](#credit-window), and it stops when the bytes that arrive do not verify against the BLAKE3 root. The node hashes the released value forward until it reaches a value it already trusts. The root never travels on the wire, because the signed voucher already carries it.

**A tick costs one hash.** Accepting a preimage needs no signature, no acknowledgement, no round trip, and no durable write before the node sends the next chunk. Preimage resistance also makes a preimage self-proving: nobody computes `keccak^(N−k−1)(s)` from `keccak^(N−k)(s)` without the seed, so a deeper preimage **is** the receipt for every chunk below it. This removes the per-interval secp256k1 signature from the payer's CPU and the matching `ecrecover` from the node's delivery path, and it leaves the node's lane advance as one in-memory index bump ([Off-chain voucher state persistence](#off-chain-voucher-state-persistence)).

#### Two payment resolutions

A chain meters bulk delivery. A signature settles exact values. The design keeps both, rather than making either do the other's work.

| Path | Resolves | Exact to | Cost |
| --- | --- | --- | --- |
| Preimage | whole chunks past the anchor | `chunk_bytes` (1 MiB) | one hash; no signature, no acknowledgement, nothing to persist |
| Voucher `amount` | any residual, including a partial trailing chunk | 1 USDC base unit | one signature |

A partial trailing chunk, or a transfer smaller than one chunk, settles through a fresh **amount-voucher**, redeemed at index 0. It does not settle through a preimage, because a preimage always advances the claim by a whole chunk. On a lane that meters no chain, the amount-voucher is sealed: its root is zero ([The sealed voucher (zero-hash root)](#the-sealed-voucher-zero-hash-root)). On a lane whose chain holds reveals, the amount-voucher folds that chain and rolls to a fresh root ([Chain length and rollover](#chain-length-and-rollover)). It still redeems at index 0. A 1.5 MiB transfer therefore pays one preimage for the first chunk plus one closing amount-voucher for the exact 1.5 MiB, and its redemption walks nothing.

| Transfer | Signatures | Walk at redemption |
| --- | --- | --- |
| Fits the credit window | 1 — deliver, then one closing amount-voucher | none |
| Large, payer closes cooperatively | 2, plus one per rollover — an opening voucher that carries `chain_root`, then a closing voucher that folds the chain and rolls to a fresh root | none |
| Large, payer disappears mid-chain | 1 — the opening voucher; the node walks the deepest preimage it holds | at most 255 hashes |

**The chain is the unilateral fallback. The amount-voucher is the cooperative close.** Signatures are O(1) per transfer plus one per rollover, and never one per chunk. The node redeems the strongest proof it holds, and cumulative `claimed − paid` accounting makes that choice idempotent: a weaker proof costs a retry and nothing more.

#### The sealed voucher (zero-hash root)

A voucher on a lane that meters no chain meters no chunk, so its whole chain section is zero: `chain_root == 0`, `chain_index == 0`, a zero preimage, and `chunk_price == 0`. Those zeros satisfy the ordinary `keccak^k(preimage) == chain_root` check. At any higher index the same check needs a value that hashes to `0`, and keccak preimage resistance makes that infeasible. The voucher is therefore **sealed at its `amount`**, and nothing can redeem more against it. Because the section is uniformly zero, `chain_root == 0 ⟺ index == 0 ∧ preimage == 0 ∧ chunk_price == 0` is what the node checks, and it is what makes the added redeem calldata compress to almost nothing on the cooperative path ([Chain walk and redemption cost](#chain-walk-and-redemption-cost)).

A real root is a keccak output, so it is `0` only with probability 2⁻²⁵⁶, and a payer that drew such a seed redraws. `0` is therefore a safe sentinel. The schema keeps one fixed shape, the field stays mandatory, and the contract gains no branch.

A voucher that carries a real root also settles exactly `amount` at index 0: the node submits the root as its own preimage, which it already holds. Both shapes reach "settle the signed amount" through the same check, so nothing tests `chainRoot == 0`.

#### Chunk sizing and the payability floor

`chunk_bytes` has three roles. It is the price quantum. It is the meter resolution. It is also the floor of the credit window. USDC's 6 decimals put a hard floor under it. A chunk that prices below one base unit rounds to zero, and a meter that ticks zero cannot charge.

The table prices chunks in the unit the contract itself uses — base units per MB, where MB is `BYTES_PER_MB` = 1,048,576 bytes — so it carries no ambiguity about whether a "GB" is decimal or binary. The governance floor is `deliveryFloor` = 1 base unit per MB; the expected market rate is 10.

| `chunk_bytes` | At the 10-unit/MB market rate | At the 1-unit/MB floor | Quantization at the floor | Verdict |
| --- | --- | --- | --- | --- |
| 100 KB | 0 base units | 0 base units | unpayable | rounds to zero at both rates |
| **1 MiB** | **10 base units** | **1 base unit** | **one whole tick** | **chosen** |
| 10 MiB | 100 base units | 10 base units | 10% | payable, but a 10 MiB meter tick |

**1 MiB is exactly one MB of price, by identity.** Because `CHUNK_BYTES` equals `BYTES_PER_MB`, a chunk prices to exactly the advertised per-MB rate — ten base units at the market rate, one at the `FeeRouter` delivery floor — with no rounding at any rate. The payability floor is therefore the existing `deliveryFloor` ([Rate-floor enforcement](#rate-floor-enforcement)) and the chain adds no constant of its own. The honest caveat is at the floor itself: there a chunk costs one base unit, the smallest amount USDC can express, so the meter quantizes fully and a partial chunk cannot be priced by a preimage at all. That residual settles through a closing amount-voucher like any other partial chunk.

The meter is therefore ~1 MiB-grained. That is four times finer than the 4 MiB voucher interval it replaces, and much coarser than the 1024-byte BLAKE3 leaf. The token sets that limit, not the hash: hashes are cheap enough to tick far finer, but USDC cannot price the tick. A coarser chunk helps only a network that runs near the floor price, and any change breaks every signature made under the old value, so it is a protocol-version change coordinated across every implementation — not a parameter.

#### One chain per lane

A released preimage is a **bearer proof**. It names no payee. Its binding to a payee comes entirely from the voucher whose `chain_root` it satisfies. Two rules follow, and both bind the **payer**:

- A signer **MUST** draw an independent, well-seeded random seed for every chain it opens.
- A signer **MUST NOT** reuse a root across providers, across pools, across its own sibling signers, or across the successive chains of one lane.

The reason is direct. One root in two vouchers makes every preimage released to the first provider a valid extension of the second provider's voucher. The second node then claims chunks it never delivered, and the payer pays twice for one tick. Per-lane watermarks bound each claim independently, but they cannot see the collision: each claim is valid under its own signature, and the contract never holds the two together.

**There is no node-side rule here, and there should not be.** Root reuse costs the payer and *pays* the node, so a node that rejects a reused root only declines revenue — anyone who wanted the money would run a build that accepts it. A node-side check would also need an unbounded, never-expiring set of every root the node has ever seen, which no lane record can hold. Reuse-avoidance is therefore a payer-side invariant enforced by the payer's own seed derivation, not a wire rejection. Its adversarial form is in [Cross-lane preimage spend](#cross-lane-preimage-spend).

The chain's scope is the **lane**, not the stream. Concurrent streams on one lane share one root and one index — see [Concurrent Streams](#concurrent-streams).

**The seed is 32 random bytes, held only in memory.** A signer draws it when the chain opens, keeps it for as long as the chain meters, and drops it with the chain. Two draws collide with probability 2⁻²⁵⁶, so both rules above hold by the draw itself. Reuse is not a rule the payer enforces against its own state; it is an outcome the draw does not produce.

There is no derivation, no master secret, and no counter — and therefore nothing to persist, nothing to synchronize between devices, and no secret at rest. A payer that holds its signing key holds everything a lane needs.

This rests on one rule, stated next: a chain is only ever extended by the process that drew it.

#### Resumption folds

**A payer never restarts a chain it no longer holds in memory.** Crossing a process boundary, a device boundary, or a self-heal from a node's watermark bundle all take the same route: fold the frontier the node proved into a fresh signed `amount`, and open a fresh chain on a fresh seed.

The fold is the rollover fold ([Chain length and rollover](#chain-length-and-rollover)) with the frontier read from the node rather than from local state: `amount_old + verified_index × chunk_price`, `bytes_old + verified_index × CHUNK_BYTES`. It needs the signing key and nothing else, which is exactly what a resuming payer has.

**The frontier a payer folds MUST be one it can prove.** A watermark bundle's `verified_index` is a number the node writes and no signature covers, so a payer that folded it unchecked would sign for chunks a lying node never delivered. The bundle carries the antidote: `tip`, the deepest preimage the node was actually handed. Preimages are unforgeable, so a payer MUST accept `verified_index` only when

```
keccak^verified_index(tip) == chain_root
```

against the `chain_root` covered by its own signature on the bundle's anchor voucher. Local hashing, no round trip. Without the check the fold is an unauthenticated invoice; with it, `verified_index` is provable delivery depth.

Within a live process the rule does not apply, and must not: a sibling stream joining a lane whose chain the payer still holds re-anchors to that chain with a zero-delta voucher instead of folding, because folding there would supersede the siblings' in-flight reveals ([Concurrent Streams](#concurrent-streams)). The rule is: if the seed is in memory, join the chain; if it is not, fold.

The cost of always folding is one signature and one fresh ladder per boundary crossing. What it buys is that a chain never has to be reconstructed — which is why the seed can be random, why nothing is stored, and why a second device holding the same key needs no shared state at all.

#### Chain length and rollover

`chain_length` is not a voucher field. The chain index is a `u8`, so the index space is `0..=255` — 256 slots, exactly one byte. Index 0 names the root and resolves to the voucher's own `amount`: the base voucher is payable on its own, and that base may already fold in a whole retired chain through the rollover fold. Indices `1..=255` are the chain's **incremental** range — each adds one `chunk_price` over that anchor. `MAX_CHAIN_LENGTH = 255` is the highest index, so at 1 MiB per chunk a chain adds up to 255 MiB over its anchor.

**The index type is the chain length, not a bound on it.** The chain index travels in a single byte, and that byte's domain *is* the index space — nothing was rounded down to fit it. The message body is `preimage ‖ index` — 32 bytes plus that one — and the frame around it adds the varint length prefix and message discriminant of [ADR 013](013-schema-evolution.md#adr-013-schema-evolution) like every other frame ([ADR 005 § Payment quantum and credit window](005-protocol.md#payment-quantum-and-credit-window)). Choosing a wider index type is what would lengthen the chain: a `u16` index would amortize signatures much further, at the cost of a wider tag on every reveal and a proportionally longer worst-case walk. The `u8` gives a fixed-width message and a walk capped at 255 hashes.

**The `uint8` cast is the walk's only bound.** `PaymentPool` extracts `chainIndex` as a `uint8` from the packed `chainMeter` word, and that cast — not a range check — is what caps the on-chain keccak walk at 255 iterations (~16k gas at full depth). A wider index removes the bound along with the type, so it would have to be replaced by an explicit one; at `u16` an unbounded walk reaches ~4.2M gas, which a redeemer pays and cannot refuse. Widening also moves `chunkPrice` inside the packed word, costs the payer a pre-materialized ladder proportional to the index space, and turns `preimage ‖ index` from a fixed 33 bytes into a varint-tagged message. None of that is prohibitive, but it is a contract change and a wire change rather than a type change, and one signature per 255 MiB is already O(1) per transfer at any transfer size.

**The byte is the index.** `chain_root = keccak^255(s)` sits at index `0`, and index `k` reveals `keccak^(255−k)(s)`, which redemption checks as `keccak^k(preimage) == chain_root`. The wire byte carries the index as itself, and the same byte is the low byte of the packed `chainMeter` word at redemption ([Voucher signatures are compact, and their signers are EOAs](#voucher-signatures-are-compact-and-their-signers-are-eoas)) — one representation end to end, with no offset on send and no increment on receipt, so no off-by-one is possible.

Index `0` is **not a dead slot**. It is the settlement case, and it pays: it resolves to `cumulative`, the amount the voucher already carries. What it does not do is add an increment, which is why it never travels the wire — a reveal at index 0 would prove nothing the voucher does not already say. So the 256 slots are one payable base plus 255 incremental steps over it, not 256 minus a wasted one.

**Rollover.** A payer rolls a chain when it exhausts it, and may roll earlier at its own discretion. The fold is the same either way and is stated in terms of the frontier actually reached, never a flat 255: the new voucher's `amount` is `amount_old + verified_index × chunk_price` and its `bytes_delivered` is `bytes_old + verified_index × CHUNK_BYTES`, with a fresh independent `chain_root`. The index resets to 0.

Both directions of that equality matter. Folding **less** than `verified_index` discards value the node has already proved, because adopting the new root retires the old chain. Folding **more** makes the payer sign for chunks whose preimages it has not released, which takes the payment past its [credit window](#credit-window). One signature per 255 MiB keeps signatures O(1) per transfer at any transfer size.

**An under-folding rollover is rejected, not salvaged.** An under-fold is a voucher that opens a chain other than the live one while the live chain has proved reveals. Its `amount` is at or above the signed anchor, and its `bytes_delivered` is at or above the signed bytes. But its `amount` or its `bytes_delivered` is less than the live claim. A voucher below the signed anchor is an ordering regression, not an under-fold. A sealed voucher at exactly the signed anchor opens no chain, and it is an ordering regression too: it is a sibling's closing voucher that arrives after a sibling opened the live chain at the same amount. The node refuses an under-fold: it adopts nothing and displaces nothing. The lane's claim is as strong after the rejection as before. The rejection carries the watermark bundle, which states the frontier the payer owes. One payer process cannot under-fold. It serializes its own issuance, and a voucher that folds must also roll, so the folded amount covers the frontier. A payer under-folds when it resumes from a watermark that trails the node's frontier. For example, a payer process sends reveals and then exits before it persists them, and the next process resumes from the last persisted watermark. That payer folds the bundle and resumes. Some payers sign an `amount` that covers the claim and a `bytes_delivered` that does not. The bundle does not advance the `amount` of such a payer. So that payer cannot fold from the bundle. The rejection is terminal, and it shows a payer bug.

### Credit Window

This section is the **payment** credit window: payment that a payer sends ahead of delivery. It is distinct from the refundable floor `M` that a node reserves against the on-chain drain of a pool ([Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)). The credit window bounds how far payment runs ahead of delivered bytes. `M` bounds how far a pool can be drawn down before nodes stop serving it.

**The node delivers only what the stream has paid for.** A node sends a frame only when the confirmed payment on that stream covers it. The balance `paid − sent` on a stream is the stream's **credit**. When the credit cannot cover the next frame, the node pauses the stream and reads the payer's next proof. The node's exposure to unpaid delivery is zero. The payer keeps the credit above zero: it sends proofs ahead of the bytes that they pay for, up to its **credit window**. The payer does not wait for a chunk before it pays for the next one, so the proof round trip is off the delivery critical path. A new stream sends no byte until its first proof arrives.

The payment quantum is the *billing* granularity, not the *delivery* granularity. Decoupling the two rates keeps single-stream throughput link-bound and not round-trip-bound. A payer that pays for one chunk at a time leaves the link idle for a full round trip once per chunk. Throughput is then at most `chunk_bytes / (RTT + service_time)` at any link capacity, and the repeated idle periods keep the transport's congestion window from reaching steady state. A window of several chunks keeps payment in flight across the round trip, so the link stays saturated.

**The window is payer policy, and it ramps with verified delivery.** The payer's credit window toward a node is `min(pay_ahead_cap, max(chunk_bytes + chunk_group_bytes, (verified − loss_weight × lost) / pay_ahead_divisor))`. Here `verified` is the count of bytes that the payer has verified from that node, and `lost` is the count of paid bytes that the payer has written off at that node. The payer keys both counts on the node's operator address, not on a lane, a signer or a NodeId, and it persists them. Thus the ramp survives a key rotation, a new pool, and a restart of either side. The floor clamps last: a `pay_ahead_cap` below the floor yields the floor, so a stream can always pay for one chunk and the leaf that completes it. `pay_ahead_cap` is an amount in USDC. The payer converts it to bytes at the rate that the node quotes, so a node that quotes a higher rate gets a smaller window in bytes. A node that the payer has not used starts at the floor. The window does not depend on any state that the node holds.

**Credit belongs to the stream.** The lane's proofs are cumulative, so the proofs of sibling streams fold into one another. A later reveal on one stream folds an earlier reveal that a sibling has in flight. So a proof states its share: each `ChunkPreimage` pays one chunk to the stream that carries it, and each `Voucher` carries an unsigned `stream_bytes` field. A closing voucher states the residual that it pays. A voucher that pays no new bytes states `0`. The node credits the stream with the share, but never more than the lane has paid and no stream has claimed. The node keeps that count, `claimed`, in memory for each lane. A share that the payer overstates, or a proof that the payer sends again on another stream, can only move the payer's own payment between its streams. The sum of the credit of all streams on a lane never exceeds what the lane paid. Credit does not carry from one stream to another. A stream that ends strands its unused credit. A lane that the node loads from disk starts with every paid byte claimed, so no new stream draws a payment that the node accepted before the load.

**A failed delivery is a write-off.** The payer counts, for each stream, what it paid and what it received verified. When a stream ends, the payer books the end once. The stream's held credit leaves the payer's per-node outstanding total. The payer then decides who ended the stream:

- **The node failed the delivery.** A read fault, a stall under the throughput floor, a short delivery, a mid-stream refusal, a rejected proof, and bytes that fail their hash all fail the delivery. The payer does not take the node's account of the reason. It writes off `paid − verified` for the stream, and that amount adds to `lost`.
- **The payer left.** A cancel, a drop, and a stop at a split are the payer's choice. The payer books no loss. The node keeps what it was paid.

Our own local fault, such as a signing failure, books no loss. `loss_weight` makes one lost byte cancel many verified bytes, so a node that fails a stream does not earn the same window back at the old rate. A node that fails once and then delivers recovers its window. The payer cannot prove a loss to a third party: its own signature authenticates what it paid, and nothing authenticates what the node delivered.

**A cache miss passes the credit upstream.** On a cache miss the node is the payer on its upstream leg ([ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)). For one stream, the node pays its upstream ahead only up to the credit that the stream holds. Thus a payer that leaves costs the node no USDC. The node's exposure on the upstream leg is its own credit window toward the upstream node, under its own cap.

**Exposure is on the payer, and the payer bounds it.** The node's exposure to unpaid delivery is zero by construction: on any pool, for any signer, from the first byte. The node keeps no ramp, no floor reservation, and no tally of a payer's abandoned streams. A lane holds its claimed count and nothing else about the payer. A fresh signer key gets nothing that it has not paid for. The payer's exposure at a node is its credit there, bounded by its credit window. A node that keeps the credit, delivers corrupt bytes, or leaves the network takes at most one window from each stream of the payer. The payer sets that bound locally, so the bound holds for any software that the node runs. The direction follows identity cost. A node is a registered operator with a persistent address and a TOKEN deposit ([ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)), and a payer that it cheats does not ramp it again. A payer key costs nothing, so credit that a node gives to one payer is credit that it gives to every key. A proof that a node holds is a claim on a pool and not settled USDC. [Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m) bounds that exposure, and the credit window does not change it.

**Payer-local policy, floored at one chunk plus one chunk group.** `pay_ahead_cap`, `pay_ahead_divisor` and `loss_weight` are payer configuration. They are not wire or governance parameters, they have no on-chain counterpart, and the two sides do not negotiate them. `pay_ahead_cap` bounds the credit that the payer holds at one node across all of its streams. A stream that holds less than one chunk group may always take one chunk past the cap, because the node sends no smaller frame, so the credit of other streams cannot starve it. A node has no parameter that lets it extend credit. A preimage pays for a whole chunk, and the last byte of a chunk is inside a bao leaf of up to one chunk group (16 KiB) that can extend past the chunk boundary. So the window is floored at one chunk plus one chunk group, and a stream can always make progress. A window at the floor gives the stop-and-wait cadence. A payer raises its cap as its confidence in the network grows, and it lowers the cap for a node that it has cause to doubt. Trust moves in one direction only: no rule lets a node extend more credit to a payer over time.

**Takedown latency.** The node runs the in-flight takedown check ([ADR 011 § Enforcement](011-content-takedown.md#enforcement)) before each send. A takedown that lands mid-stream stops delivery at the next frame. The stream's unused credit is stranded, which bounds the payer's loss to one window.

**Defaults.** `pay_ahead_cap` defaults to the price of 64 MiB at the default node rate, `pay_ahead_divisor` to 2, and `loss_weight` to 20. A drop can strand a stream's window, up to 17 MiB at 100 MiB/s and a 150 ms round trip. At the market rate, 17 MiB costs about $0.00017. A payer that wants to lose less keeps a smaller window. `chunk_bytes` is a fixed 1 MiB constant. The window's floor is `chunk_bytes` plus one 16 KiB chunk group. To keep a stream link-bound, the window covers the bytes in flight, `rate × RTT`, plus one chunk: a stream at 100 MiB/s needs about 7 MiB at a 50 ms round trip and about 17 MiB at 150 ms. Accepting a preimage costs the node one keccak and one advance of the lane's in-memory index, so a 1 MiB quantum carries neither a signature nor a disk commit of its own. The cap is small in USDC on purpose. The sum of the windows that all payers hold at one node is what that node takes if it leaves the network, and a small cap keeps that sum small against the revenue that the node gives up when it leaves.

**Durability is preserved.** The credit window does not weaken the replay guard of [Off-chain voucher state persistence](#off-chain-voucher-state-persistence): the node advances a lane's watermark and chain index in memory as soon as it accepts a proof. There is no per-voucher acknowledgement on the wire. The node's delivery is the implicit acknowledgement. A crash can lose a watermark advance that the background flush has not yet written to disk. A lost watermark advance widens the frontier that an honest stream resumes across. It does not let a node collect an already-redeemed voucher twice.

### Pool solvency and the refundable floor `M`

The contract enforces the per-signer cap, but the cap gives **isolation, not solvency**. The cap stops any one signer from over-drawing; it does not stop the *sum* of signers from exceeding the deposit. The flexibility the pool exists for — one signer draws heavily while others draw nothing — over-provisions the pool (`Σ caps > deposit`), so it can be drawn dry and the last outstanding vouchers eat the shortfall (the **tail**). Solvency is therefore a **node serving policy**, not a contract invariant. The contract is unchanged by any of this — it still just holds the deposit and pays `min(desired, remaining)`.

**The core fact — nodes serve partly blind, but only to *other parties'* vouchers.** A voucher is only certainly backed once redeemed. Before that a node cannot see other nodes' or other lanes' outstanding vouchers against the same pool, so it cannot know the pool is over-committed. A node is never blind to the pool *itself*: it confirms the pool on-chain before it serves.

**Admission confirms the pool on-chain.** Before a node admits the first stream on a pool it has not yet confirmed, it reads the pool's on-chain state once — owner, remaining balance (`deposit − totalRedeemed`), and lifecycle — and caches it. A requester that proves it holds a lane on the pool hears `Unfunded` when the pool is `Closing`, or when its remaining balance less the reserved floor `M` cannot cover one chunk at the node's rate. Any other requester hears `NotFound` for the same state. Every requester hears `NotFound` when the pool has no on-chain record or is `Closed`. A client recovers from `Unfunded` through a funding recovery step. It recovers from a pool with no on-chain record, or a `Closed` pool, through the pool reads in [Funding recovery](#funding-recovery). The read is one call on the connection-open path, never the byte path, and a later stream on a confirmed pool reuses the cached state, so a repeat fetch does no on-chain read. A node that cannot reach the chain to confirm an unknown pool refuses that pool with `NotFound` and keeps serving the pools it has already confirmed. A node never serves an unconfirmed pool on faith; there is no serve-on-unknown-pool path. A request with no verified client binding names no lane and is never served, so the node refuses it `NotFound` before the read. The node batches these admission reads, with one call in flight on each `PaymentPool` at a time. The reads that arrive while a call runs go out together in the next call: `getPoolsByIds` for pools, `getAuthorizations` for signers and `getIssuers` for capability issuers. So a flood of unseen pools, signers or issuers costs one call for each batch, not one call for each request, and no requester can make the node refuse the reads of other requesters. A request that no batch takes within a short wait is refused `NotFound`, and the node records no fault against its pool. The node reads a signer only for a requester that holds a lane on this node or presents a capability signed by the confirmed pool owner or a confirmed issuer. Any other requester costs no signer read and is refused `NotFound` as an unknown lane.

**A funding refusal names its class to the proven requester only.** `M` is node policy, not a protocol constant, so a client cannot size its reserve to every node's exact `M`. A client needs to tell "this node will not serve at my funding" from "this node cannot serve now", or a drained pool looks like a miss and the fetch waits forever. So a node that refuses on funding answers `Unfunded`. The funding gates are reached only past the lane-ownership proof: the request carries a client binding whose signer holds a lane on this node or a verified capability for the pool. That party already reads the pool's on-chain `remaining` and its signer's `{cap, expiry, spent}`, so the class leaks it nothing it cannot compute. Any other requester gets `NotFound` for the same state, so a requester without that proof cannot tell "no such content" from "this pool cannot pay", and pool and signer state stay unmappable off the wire (see [Discovery-open load](#discovery-open-load)). The refusal is money-safe: the client adds funds only when no node serves, and again only after verified progress ([Funding recovery](#funding-recovery)).

**The funding refusal reveals a requester-only bound on `M`, not `M` itself.** An `Unfunded` refusal on the floor proves that `remaining − M` is below the price of one chunk. The requester knows `remaining`, so it learns an inequality bound on the node's private `M`. By topping up over many fetches it could binary-search toward `M`. It never learns `M` outright. This search costs real deposits and is open only to a proven requester, not a free enumerator, so the residual is a slim, requester-only, self-funded leak. We accept it: naming the class to the party that can act on it, and only that party, is worth an inequality that party could already approximate.

**Capability validity is an admission gate.** A stream carries a capability that delegates spend to the stream's voucher signer. The node admits only when the capability's signature recovers to the confirmed on-chain owner or to an issuer that the node confirms with `getIssuers`, and the capability is unexpired. The contract registers the signer at redemption time, not at admission.

**Admission confirms the signer's registration.** A node reads the signer's on-chain `{cap, expiry, spent}` at admission. The read is one call on the connection-open path, cached briefly, so a repeat fetch does no on-chain read.

- **Unregistered signer.** It has spent nothing on-chain. It admits on its presented capability.
- **Registered signer.** The node refuses `Unfunded` when the registration has expired, or when `cap − spent` cannot cover a serve floor. A signer that has spent its cap at other nodes is refused here, not served for vouchers the node can never redeem. A signer's `cap` is shared across every provider ([Deposit Economics](#deposit-economics)).
- **Read fault.** When the read fails, the node uses its last registered read of the signer, whatever its age. `cap` and `expiry` only grow, so an old read of them is a safe lower bound. The node uses the `spent` of that read; the 30-second pool refresh keeps it recent while the signer has a live lane. The node does not use an old unregistered read, because a registration can land at any time. When the node holds no registered read, it refuses the pool as unconfirmed with `NotFound`, not as a spent cap.
- **Held terms.** The lane holds the `cap` and `expiry` of the presented capability. The voucher path refuses a voucher past the held `cap` or `expiry`. The node's first redemption for the signer lands the presented capability, so the registration covers the held terms ([Capability delegation](#capability-delegation)).
- **Registered expiry after redemption.** When a redemption that carries a `CapabilityReg` lands, the node reads the signer's registration back and persists the registered expiry. The registered expiry is at least the attached one, and it is later when another provider landed a capability with a later expiry.

**The mechanism — a refundable minimum remaining deposit `M`.** A node stops serving a pool once its on-chain **remaining balance reaches `M`**. The reserved `M` then covers every outstanding in-flight voucher, so **no node is ever stiffed — the tail is structurally zero** — and whatever `M` is not needed **refunds to the owner** at close. `M` is *locked but returned*, not spent, so it can be sized generously at only a temporary-lock cost, never a real loss. That is strictly better than sizing the deposit large to *dilute* the tail (where the tail is a genuine loss you merely make a small fraction of): with `M` the tail is zero and the deposit stays withdrawable — the owner always recovers `≥ M − in-flight`.

**Node logic collapses to three lines:**

1. serve while remaining balance `> M`;
2. batch-redeem a chunk of lanes once its aggregate unredeemed value clears a redemption floor `t`;
3. stop serving at remaining balance `≤ M`.

A chunk is one `redeemMany` transaction. The node packs lanes into chunks and submits a chunk only once the aggregate unredeemed value across that chunk's lanes reaches `t`. Every lane in a submitted chunk settles, so a small (dust) lane rides alongside the larger lanes that cleared the floor. A lane that accepts no voucher for half a redeem interval is idle. An idle lane also redeems when its unredeemed value reaches the idle floor of its payment chain (`redeem_idle_floor_micro_usdc`, default 0.01 USDC). If its chunk stays below `t`, the idle lane redeems alone. The idle floor is about five times the gas of one first-time lane, so an idle lane that redeems alone pays for its transaction. When a lane redeems depends only on its value and its vouchers. It does not depend on the cap, the expiry, or the spend of the lane's capability. The redeemer also splits a sweep into at most `redeem_max_vouchers_per_tx` vouchers per transaction, so no single chunk exceeds the block gas limit.

The floor `t` is a **gas knob**, not a security parameter: a larger `t` means fewer, fatter redemptions. It is trust-graduated for gas efficiency — a trusted, never-draining pool redeems lazily (large `t`), a fresh pool eagerly (small `t`) — but trust is now purely a gas concern. **`M` is the security parameter.**

**Sizing.** `M` reserves the **proved-but-unredeemed** tail: every lane's unredeemed value between the moment it crosses its redemption threshold and the moment a node actually redeems. That value includes the chain frontier, not just the signed cumulative, so a lane metering against a live chain can owe up to `MAX_CHAIN_LENGTH × chunk_price` more than its last signature shows. `M` is sized against the extended claim. `M` covers the worst case of that tail, `M ≥ N · t` (fan-out `N` × per-lane threshold `t`). Equivalently `M = k · ρ · B · Δ`, where `ρ` is the price per bandwidth-time (`$0.00125` per Gbps·s at the `$0.01/GB` market rate), `B` is the maximum aggregate bandwidth the pool is defended against (fan-out × per-node throughput), `Δ` is the **detection delay** (how fast nodes notice the balance crossing `M` and stop — chain-dependent; see [Appendix: Governance Chain and Payment Chain Admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission)), and `k ≈ 2` is a safety factor. The per-lane threshold is `t = ρ · V · Δ` for a lane serving at bandwidth `V`. There is no un-vouchered tail to bound: a node sends only bytes that the stream has paid for ([Credit Window](#credit-window)).

**`M` kills both the tail and node-vs-node racing.** Racing existed only because a *draining* pool had insufficient funds for everyone; with `M ≥` in-flight there is always enough to pay every outstanding voucher, so no node eats a shortfall and there is nothing to race for. One refundable reserve resolves both, which is why it replaces the whole dynamic-window apparatus.

**`M` is node policy, not a contract field.** The contract holds the deposit and pays `min(desired, remaining)` regardless; nodes enforce `M` by watching the on-chain remaining balance (`deposit − totalRedeemed`) and refusing to serve past it. A pool MAY declare its expected fan-out as an off-chain hint so the nodes serving it size `M` consistently.

**Mid-stream re-check cadence.** A node re-reads a live stream's pool solvency on a bounded wall-clock cadence, not at every voucher boundary. The credit window bounds delivery ahead of the last *collected* voucher, not ahead of the last *solvency-verified* point, so a shared pool that other lanes drain `remaining` down mid-stream keeps collecting individually-valid but no-longer-redeemable vouchers until the node re-reads solvency. The re-read source refreshes only as the node folds on-chain redemptions, so re-reading it faster than that refresh returns the same value; and per-stream throughput is bounded, so a wall-clock interval `T` bounds worst-case over-delivery on a drained pool to `T ×` the per-stream rate. The node reacts to a mid-stream drain within one interval rather than within one voucher boundary; the widened margin is bounded and the on-chain `redeem` (which pays `min(desired, remaining)`, partial-on-drain) remains the backstop. The pool re-checks also run between the proofs of one recoup batch when that batch lasts longer than one interval. A slow payer can keep a batch open across many proof waits. On a serve miss, each credited proof also lets the node pay its upstream for more bytes. This interval is a term of the detection delay `Δ` above.

**Mid-stream pool close re-check.** A node serves a live stream only while the stream's pool is `Open`. This is the admission rule, and the node holds it for the whole stream. It runs this check on the same bounded wall-clock cadence, before the solvency test. The check stops the stream in two cases. In the first case, the pool is `Closing`. In the second case, the node's pool view no longer holds the pool. The view keeps the pool of each admitted stream until the pool is reclaimed or a re-anchor read finds it `Closed`, so the pool closed during the stream. A `Closing` pool takes no top-up, so its owner is winding it down. An owner who rotates a pool drains it: the owner stops funding new capabilities on it and opens the next pool. The owner calls `initiateClose` after the streams on the pool end. The node stops at `Closing`, so it has the whole dispute window to redeem the vouchers that it holds. The node sends `PoolExhausted` in-band, so the client takes the same funding step as for a drained pool. A `Closing` or `Closed` pool reverts `topUp`, so the owner opens a new pool. A node with no pool view (a test or development setup) does not run the check.

**Mid-stream signer cap re-check.** A node re-reads a live stream's signer cap headroom on the same bounded wall-clock cadence. A signer's `cap` is shared across every provider ([Deposit Economics](#deposit-economics)). The pool solvency re-check above does not catch a drain of one signer's cap: the pool's `remaining` stays healthy on the other signers' budgets while this signer's `cap − spent` falls to zero. So the node tests one more quantity each interval — `held_cap − spent` — where `held_cap` is the cap the node holds on the lane from admission (the presented cap) and `spent` is the signer's settled total across every provider. The node reads `spent` from the same folded on-chain redemptions the pool re-check reads, so the check adds no chain call. The node stops the stream when this headroom can no longer cover a serve floor. Without the re-check the node keeps delivering to a signer that can no longer pay, and the loss grows with the blob size — the large-file workload this network serves. The re-check under-counts `spent` for a signer whose pre-admission spend is not yet folded; it then over-states headroom and does not stop, which is the fail-toward-serving direction. This is safe: the admission cap check above already refuses an already-spent signer, so the re-check only catches a drain *after* admission, which the folded deltas show. The on-chain `redeem` (`min(desired, cap − spent)`) remains the backstop, so this re-check only bounds over-delivery; it is not a correctness gate. The bound it holds is the cross-node fan-out residual below, applied per stream rather than closed.

**No per-relationship rate ramp — trust never gates delivery rate.** The security bound is the reserved floor `M`, not a per-relationship earned window. A node does **not** throttle a pool based on its history with that pool. A first-time pool and an established pool follow the same rules. A node keeps no credit window and no ramp. It sends what a stream has paid for, on the first stream of a new pool as on any other ([Credit Window](#credit-window)). Trust affects only redemption *cadence* (`t`, a gas concern), never delivery rate. The only caveat is fan-out *width*, not per-stream rate: a fresh pool spread across very many nodes at once can reopen the bounded tail below. We accept this residual; it is never a reason to slow any single stream. A fresh `(node, pool)` pair pays no cold-start penalty: the node delivers what the stream has paid for from the first stream.

**No un-vouchered exposure.** A node sends only bytes that the stream has paid for ([Credit Window](#credit-window)), so it has no un-vouchered floor to bound. It keeps no floor accumulator, no per-signer cap, and no memory of a signer's past streams. One signer on a shared pool cannot take delivery from the pool's other signers, because no signer holds credit that the node gave. A fresh signer key gets nothing that it has not paid for, so a signer that opens a stream, leaves, and repeats takes nothing.

**Residuals (honest):**

- **Fan-out.** `M` gives a zero tail only up to fan-out `N = M/t`. A pool fanned wider than the `M` it reserves reopens a bounded tail. We accept this residual rather than build machinery against it: each node's exposure to a fresh pool is only its own small redemption threshold `t`. Enlarging the aggregate tail forces the attacker to fan across proportionally many nodes and to physically pull real bytes from each — a real egress cost. Self-dealing is separately taxed by the protocol share. Sizing `M` for the expected fan-out closes this residual in the common case: honest clients are sticky and do not fan a brand-new pool across hundreds of nodes at once. This vouchered tail is the node's only exposure to a payer. A node fronts no un-vouchered bytes ([Credit Window](#credit-window)), so there is no second tail.
- **Self-dealing.** A client that also runs a node can serve itself below `M` and recover the deposit rather than spend it on honest service. Structurally unpreventable (no delivery oracle), but **taxed** by the protocol share. The protocol share goes to the fee recipient and is unrecoverable, so size the deposit against the recoverable fraction ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) owns the wash-trading economics). Escrow must be un-yankable — reclaim only after the close grace window — so the deposit cannot be pulled ahead of a redemption.

### Concurrent Streams

When multiple streams from the **same signer to the same node** run at once, they share that lane's **single chain and cumulative counter** (per `(pool_id, signer, provider)`). Streams to different nodes, or from different signers, are independent lanes. The rules within one lane:

1. **One preimage per whole chunk, per stream.** The payer releases one preimage on a stream for each whole chunk that it receives on that stream. Each preimage is the next index of the lane's one chain.
2. **One chain at a time, shared by every stream.** A lane meters against one `chain_root` until it rolls. A stream that joins a live lane is anchored to that root and continues its index; it MUST NOT open a second root ([One chain per lane](#one-chain-per-lane)). The anchor itself is tracked per stream, so a rollover cannot strand a sibling mid-chain.
3. **Proof routing.** Vouchers and preimages advance one lane-wide claim, whichever stream carries them. The node pays each stream's outstanding chunks from that claim (see **A metering voucher pays no whole chunk** below).

**Example:** A signer has stream A (blob X) and stream B (blob Y) on the same lane. When A delivers a whole chunk, the signer releases the next preimage of the lane's chain on A. When B delivers a whole chunk, the signer releases the next preimage on B. A partial chunk at the end of a stream settles through that stream's closing voucher. The chunk size is a protocol constant, so the node and the signer agree on every boundary.

A cumulative voucher is self-describing and therefore order-free: a higher `amount` supersedes a lower one, and a stale one pays only from headroom (see **A stale proof pays its chunk in full from headroom** below). A preimage is not. It carries no amount, and its worth comes from its depth in the chain, so two rules place it.

**Rule 1 — each stream anchors itself.** A bare preimage does not name its chain, so the node needs a per-stream anchor to place it. Each stream therefore holds its own `(anchor voucher, chain_root, verified, tip)`, seeded when that stream receives a `chain_root` voucher: `verified = 0` and `tip = chain_root`. A preimage that arrives on a stream with no anchor is rejected `UnanchoredPreimage`; because the condition is per-stream it is decidable, which a lane-wide reading would not be.

> **On each stream, the epoch's `chain_root` voucher precedes that stream's preimages for that epoch.**

The payer sends a stream's root voucher immediately before that stream's first reveal, not at stream open. After a rollover, the payer sends the new-root voucher on **each** stream immediately before that stream's next reveal — not on one stream in the hope that the node propagates it. A stream that makes no reveal sends no anchor voucher: its closing voucher is its only voucher. QUIC orders messages within a stream, so each stream's preimages for the old chain are read against that stream's own old root before that stream's own roll voucher arrives. A fast stream that has already adopted `R₂` cannot invalidate a slower sibling still finishing `R₁`. Nothing needs a rendezvous, and the payer never has to know how far the node has processed any stream.

A voucher at or below the signed watermark advances nothing. The node treats it as **already satisfied** (see [Voucher ordering](#voucher-ordering)). A metering voucher of that kind pays no whole chunk, so the node never refuses it. Re-sending the current root voucher on a stream that has it is therefore free.

The payer releases a reveal only under the root that the stream carries. It checks this under the lock that serializes its issuance, because a sibling can roll the lane after the stream sends its root voucher. When the lane has moved, the payer re-anchors the stream first.

**A metering voucher pays no whole chunk.** The node pays each outstanding chunk of a stream from lane headroom. Lane headroom is the proved bytes that no stream has claimed. A reveal, a sealed voucher, and a voucher that settles a partial closing chunk take bytes from headroom. A voucher that carries a live `chain_root` does not take a whole chunk. It advances the watermark and anchors its stream, and the stream waits for its reveal. The reason is the open, re-anchor, and rollover vouchers. Such a voucher can fold a reveal that a sibling stream carries and that the node has not read. If the voucher took the chunk, the sibling's reveal would find no headroom. The sibling would then wait for a proof that the payer never sends.

**A chunk stays owed until proofs pay all of it.** A proof that is not stale takes at most the headroom it finds, so it can pay part of a chunk. The rest of the chunk stays owed, and it still counts against the credit window. The stream reads more proofs for it. The node reads a limited number of proofs for one chunk. A payer that uses them up without paying the chunk ends the stream. The chunk's delivered size decides whether a metering voucher may pay it, not the part that is still unpaid. A whole chunk that a proof paid in part is still a whole chunk, so a metering voucher pays none of it.

An honest payer never gets a partial credit. Each of its proofs claims every byte that the payer's earlier proofs on the lane claim, plus the proof's own chunk. So when the node reads the proof, the lane headroom covers that chunk. A partial credit comes only from a payer that claims less than the bytes it received. The stream then waits for the rest. When the proof budget runs out first, the node rejects the stream `AmountRegression` with the watermark bundle, so a payer whose ledger trails the node's reseeds and resumes. After a stream's last reveal, the payer sends only that stream's closing voucher on it. It sends no open, re-anchor, or roll voucher there. This keeps a closing partial chunk from taking the headroom of a sibling's proof that the node has not read.

**A stale proof pays its chunk in full from headroom.** A proof is stale when the lane already holds its payment. A stale proof is a voucher at or below the signed anchor, or a reveal that folds nothing. An honest payer pays each chunk with one proof. The later proof that moved the lane past a stale proof folded its payment. A metering voucher takes no whole chunk from headroom. An honest stale proof therefore finds its whole chunk in lane headroom. A stale proof that finds less comes from a payer whose watermark trails the node's watermark. An example is a payer that restarts after it lost accepted vouchers. That payer thinks the chunk is paid, so no later proof pays it. The node therefore rejects the stale proof `AmountRegression` with the watermark bundle, and it credits nothing. The payer reseeds from the bundle and resumes. The node decides at the proof that pays the chunk. For a whole chunk under a live chain, that proof is the reveal, not the metering voucher before it. A stale payer and an honest sibling that lags look the same at the voucher. Only the headroom tells them apart.

**Rule 2 — the deepest preimage wins, per stream.** On the anchored stream the node holds the deepest preimage it has verified (`tip`) and that preimage's index (`verified`). On a reveal at `index`:

- `index ≤ verified` — already covered. The node ignores it and hashes nothing.
- otherwise — the node accepts it when `keccak^(index − verified)(preimage) == tip`, then adopts it as the new `tip`.

There is no over-long-index check to make: the wire index is a `u8` and `MAX_CHAIN_LENGTH` is 255, so an index past the end of the chain cannot be encoded. The walk is bounded at 255 hashes by the type, which is a stronger guarantee than a runtime comparison. Placement is by index rather than arrival order, so a fast stream may skip indexes a slower one has not reached.

**The lane's claim is a maximum, never a sum.** With several streams anchored — possibly on different roots across a rollover — the lane's claim is the largest of the highest signed `amount` and, for each stream, that stream's anchor `amount + verified × chunk_price`. It is not a sum: a rollover voucher already folds the retired chain into its own `amount` ([Chain length and rollover](#chain-length-and-rollover)), so adding the streams together would count those chunks twice.

Per-stream anchoring is about *placing a preimage*. It does not shard the money: the lane keeps one chain at a time and one lane-wide claim. Each stream holds its own credit, and the node gives a stream credit only from lane payment that no stream has claimed ([Credit Window](#credit-window)). Per-stream chains would multiply rollovers and therefore signatures, which is the cost the chain exists to avoid. The payer is one process, so it serializes the chain index and the rollover decision under a local lock while bytes stream concurrently.

See [ADR 005 — Payment lanes and concurrent streams](005-protocol.md#payment-lanes-and-concurrent-streams) for wire-level details.

### Redemption and Close

> **Fee routing model.** A redemption pays the operator `operatorBps` of the paid amount in the same transaction. The rest accrues in `pending[operator]` until a sweep. Details: [FeeRouter Integration](#feerouter-integration).

**Redemption is the settlement primitive.** A node redeems its vouchers on-chain whenever it chooses, while the pool is `Open` or in the grace window. Redemption pays `msg.sender` and is final — it needs no dispute window, because a voucher is a signed, cumulative, monotone claim by a capped signer and a node redeems only its own lane. `redeemMany(batches[])` is the only entry point — one `{poolId, capabilities[], vouchers[]}` group per pool, and a single lane is a one-pool batch of one. Per voucher:

1. **Register the signer once.** On the first redemption for `(poolId, signer)`, verify the owner's signature on `capability` and store `authorized[poolId][signer] = {cap, expiry, spent: 0}`. A capability with a zero `cap`, or an `expiry` at or before the redemption block, can pay nothing and is not recorded, so it cannot take the signer's registration ahead of a live capability. Every later redemption for that signer omits `capability` and rides the stored registration; a node reads `authorized[...]` by `eth_call` to confirm a signer and its cap without ever holding the capability. The owner-signature check happens once per signer, not per voucher.
2. **Check expiry.** Reject if `block.timestamp >= authorized[poolId][signer].expiry`. This is the only time bound that gates settlement, and it is safe because the node holds `expiry` in advance and stops serving before it (see [Revocation](#revocation)).
3. **Bind the payee, then resolve the claim.** The voucher entry carries no payee field. The contract rebuilds the EIP-712 hash with `msg.sender` as the `provider`, so a voucher signed for another node recovers the wrong signer and is rejected as `InvalidVoucherSignature`. It then resolves the chain: split `chainMeter` into `chunkPrice` and `chainIndex`, require its reserved 23 bytes to be zero, apply `keccak256` to `preimage` exactly `chainIndex` times, and require the result to equal `chainRoot`, rejecting the voucher as `BadPreimage` otherwise. `chainIndex` needs no range check — it is extracted as a `uint8`, so it cannot exceed `MAX_CHAIN_LENGTH` (255) by construction. The claim is `claimed = cumulative + chainIndex × chunkPrice` over `claimedBytes = bytesDelivered + chainIndex × CHUNK_BYTES`. There is no branch and no optional field here: a sealed voucher (`chainRoot = 0`) at `chainIndex = 0` with a zero preimage satisfies the same check with zeros and resolves to exactly `cumulative`, and a real-root voucher at index 0 does the same with the root as its own preimage. Redemption is cumulative — the voucher carries no nonce.
4. **Compute the payable amount.** With `w = watermark[poolId][signer][provider]`: `desired = claimed − w.amount` (the still-unpaid portion this voucher and preimage authorize), `capRoom = cap − spent`, and `remaining = deposit − totalRedeemed`. Then `paid = min(desired, capRoom, remaining)`. The pool applies no byte clamp ([Rate-floor enforcement](#rate-floor-enforcement)), so bytes proved by preimage carry the same per-byte price obligation as bytes proved by signature.
5. **Pay, or skip if nothing is payable.** If `paid == 0` the voucher is transient-empty: it writes **no** state and moves no funds, and the batch skips it rather than reverting, so the node simply retries later (after a top-up, or with a higher voucher). Otherwise: `bytesDelta = claimedBytes > w.bytesDelivered ? claimedBytes − w.bytesDelivered : 0` (clamped at zero); `bytesPaid = mulDiv(bytesDelta, paid, desired)` (the **paid-proportional** byte count — `== bytesDelta` when `paid == desired`); advance `w.amount += paid`, `w.bytesDelivered += bytesPaid`, `spent += paid`, `totalRedeemed += paid`, and add `paid` / `bytesPaid` to the batch totals the one settlement call carries. The `bytesDelta` clamp settles the money owed even when a claim's `claimedBytes` has not advanced past the lane's paid bytes: the signer already committed the higher cumulative value, so the money is owed and settles, while the byte credit for that redemption is zero and the byte watermark holds — it recovers on a later voucher whose `bytesDelivered` advances again. This keeps the money axis (payment) independent of the served-bytes axis (vote weight) and denies any DoS from a bytes-regressed voucher.

**Partial redemption is retry-safe.** The lane watermark tracks the cumulative amount **actually paid**, not the claim the node presented. When a drained pool covers only part of `desired`, `w.amount` advances by just `paid`, so re-presenting the *same* voucher and preimage after the owner tops up collects the remainder — `desired = claimed − w.amount` is still positive. A node never loses an over-committed voucher to a transient drain; it loses value only if the owner closes and reclaims without ever topping up, bounded by the reserve `M` the node keeps against the pool ([Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)). Because payment is `claimed − paid`, replay is automatic: an already-paid or stale claim — a lower `cumulative`, a shallower `chainIndex`, or a superseded chain — computes `paid == 0` and is skipped, moving nothing. The claim is resolved fresh on every call, so the chain needs no anti-replay state of its own and none is stored. `min(desired, capRoom, remaining)` is the solvency backstop — the pool never goes negative, and no signer can cause more than `cap` USDC to leave the pool, since `spent` is the cumulative USDC actually paid on its behalf and `paid` is capped by `cap − spent`.

**The chain walk is fallback-only, not a per-redeem tax.** A sweep redeems the **strongest claim** it holds on a lane — the maximum over the latest signed voucher at index 0 and any retired voucher extended by the deepest preimage the node still holds. In the cooperative path the strongest claim is always a signed voucher: each rollover emits one whose `amount` already folds in the chain it retires, and the close emits the zero-root voucher. Both redeem at `chainIndex = 0` and walk nothing. The un-rolled tail since the last rollover defers to the next rollover or close, and cumulative `claimed − paid` loses none of it. A node walks a preimage only when the payer vanishes mid-chain and the node claims that sub-rollover tail — at most once per abandoned stream, capped at one chain — which is the case where the alternative is collecting nothing. Amortized across all deliveries, the walk adds a negligible amount of gas. What PayWord genuinely adds to every redemption is calldata, not compute; [Chain walk and redemption cost](#chain-walk-and-redemption-cost) prices both.

**Rollover is safe because payment is cumulative — provided the fold is right.** A signer ends a chain by signing the next voucher with `cumulative` set to the frontier that chain actually reached (`amount_old + verified_index × chunkPrice`), plus a fresh `chainRoot`. A node that is offered a voucher folding *less* than the index it has verified refuses it ([Chain length and rollover](#chain-length-and-rollover)), so it never has to hold a retired chain alongside a live one: the lane meters exactly one chain, and the only way a chain is retired is by a signature that already paid for everything it proved. Redemption needs no on-chain sequencing rule either way — payment is `claimed − paid`, so redeeming a superseded chain after a newer one computes `paid == 0` and is skipped.

**The sharded register.** Two mappings, both written lazily on first touch:

- `watermark[poolId][signer][provider] = {amount, bytesDelivered}` — the cumulative USDC and bytes **paid** on that `(signer, node)` lane. Monotone and per-lane: independent accounting, automatic replay-safety (pay = claimed − paid), and `(payer, payee)` attribution. Each node redeems only its own lane, only vouchers naming it.
- `authorized[poolId][signer] = {cap, expiry, spent}` — the signer's registration and running **paid** total across all nodes, so the per-signer cap is enforced in aggregate without iterating lanes.

**Batch redemption.** `redeemMany(batches[])` registers signers and redeems lanes across many pools in one transaction. Each `batches` entry is a `{poolId, capabilities[], vouchers[]}` group: `capabilities` (each a `{signer, spendingCap, expiry, r, vs}` registration — five words, carrying an EIP-2098 compact signature) and `vouchers` (each a `{signer, cumulative, bytesDelivered, r, vs, chainRoot, preimage, chainMeter}` claim — eight words, carrying an EIP-2098 compact signature and the packed `chunkPrice`/`chainIndex` word, applied with the arithmetic above). Within a group the call registers every capability first — verifying that the owner or an issuer signed it and raising `authorized[poolId][signer]` to the larger value of each field, a no-op for a capability that raises neither — then redeems every voucher. Separating registration from the voucher decouples the two: a signer is registered by its own capability entry regardless of whether any voucher for it pays, so a skipped voucher never loses a registration.

**Grouping by pool is what makes the per-pool work per-pool.** A pool names itself once for its whole group rather than once per entry, so the pool's status gate is read once, its `totalRedeemed` advances in one write at the end of the group, and it emits one `PoolRedeemed` carrying an entry per lane that paid — however many lanes it carries. Emitting once per group rather than once per lane matters more than it looks: a log costs a base charge plus a charge per topic before it carries any data at all, so a per-lane event would spend most of its gas re-stating the pool and the payee. The group's solvency bound is read once as `deposit − totalRedeemed` and drawn down in a local, so each voucher is bounded by what earlier vouchers in the same group already took and a batch can never overdraw the pool. This matters because a lane is free to open while a pool is not: an adversary funds one pool and spreads dust across many lanes, so the per-lane cost of a batch is what sets the floor on the balance a node can afford to collect. A voucher that would pay `0` — drained pool, already-paid or stale voucher, expired capability, cap reached, or a signer neither registered nor covered by this call's `capabilities` — is **skipped, not reverted**, so one empty lane never sinks the batch; a skipped voucher simply gets no `lanes` entry, and the call returns the total paid. **The batch settles once.** Every voucher is redeemed for `msg.sender`, so every voucher that pays pays the same payee. The loop advances the lane watermarks and accumulates the amounts and paid-proportional byte counts, then pays `msg.sender` its `operatorBps` share of the batch total once and adds the remainder and the byte total to `pending[msg.sender]`. An all-empty batch writes nothing. The operator share therefore rounds once per batch instead of once per voucher.

**A bad claim is rejected, not reverted.** A structurally-invalid entry is caller error, not transient pool state. The call skips it, writes no state for it, and reports it. One bad claim never blocks the rest of the batch. These are the rejections, each with a reason code:

- `PoolClosed`: the pool is `Closed`, or `Closing` at or past its dispute deadline. The call skips the whole group, its capabilities included.
- `InvalidCapabilitySignature`: a capability's signature recovers to neither the pool owner nor a key the owner ever made an issuer. The call skips that capability. A voucher of its signer then pays only under an earlier registration. A capability from a revoked issuer past its deadline is not a rejection: like a capability whose `expiry` has passed, it registers nothing and gets no item.
- `InvalidVoucherSignature`: a voucher signature does not recover to its signer for `msg.sender`. This is also how a voucher signed for another node surfaces.
- `BadPreimage`: the preimage does not hash to `chainRoot` in `chainIndex` steps.
- `ChainMeterReservedNonZero`: the packed `chainMeter` word has a non-zero reserved byte.
- `ClaimOverflow`: the chain-extended claim does not fit `uint64`.

The call emits one `ClaimsRejected(provider, items[])` when it rejects at least one entry. Each item is `{poolId, signer, reason}`, in input order. `signer` is zero for `PoolClosed`. A transient-empty voucher is not a rejection and gets no item. The checks are return codes, not `try`/`catch`. A rejected entry writes no watermark, `spent` or `totalRedeemed`, so a rejection adds no replay, double-pay or reentrancy path. `redeemMany` pays only `msg.sender`, so a bad entry can harm only the node that submitted it. A revert that is not about one entry still reverts the whole call: a failed operator-share transfer, for example.

Each entry carries its own walk, so a batch's walk cost is the sum of its entries' `chainIndex` values, and a batch of settlement vouchers walks nothing at all.

**Close and reclaim.** Redemption pays nodes; close returns the owner's unspent remainder. There is no adversarial close: the owner submits no vouchers on any node's behalf, so a close can never understate a node's earnings, and no third-party dispute path is needed. `closePool(poolId)` (owner only) sets status `Closing` and starts the grace window (`disputeDeadline = block.timestamp + disputeWindow`, 48 hours in the reference deployment). Nodes may still redeem during `Closing`. After `disputeDeadline`, `reclaim(poolId)` transfers `deposit - totalRedeemed` to the owner and sets status `Closed`. A node that has not redeemed by the deadline forfeits its outstanding vouchers. A pool does not expire, so a node's only deadlines are the grace window (after an owner close) and each signer's capability `expiry`; a diligent node redeems within its capability-bounded serving window, so this is the node's own cash-flow choice, not a theft surface.

**Served-bytes and vote weight are unaffected.** Every batch adds its paid-proportional byte counts to `pending[operator]`. A sweep carries them to the governance-chain `FeeRouter` as the bytes feed. The `FeeRouter` credits `bytesPerEpoch[operator][epoch]`, the trailing-window served-bytes accumulator read by `DecdnGovernor._getVotes` per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). Counting only paid bytes keeps per-byte revenue and vote weight both derived from real, floor-priced client USDC even in the drained-pool case.

### Revocation

The contract cannot tell a voucher for *already-rendered* service from one for *future* service — a signed voucher is a signed voucher, and there is no delivery oracle. So any mechanism that refuses a validly-signed voucher risks stealing service a node already delivered. There is therefore **no redemption-gating epoch**: gating settlement on an epoch the owner can bump would let the owner refuse payment for vouchers already served — theft of rendered service. Revocation is the capability `expiry`, the settlement gate.

The node knows `expiry` in advance, so this gate is safe. The node stops accepting a signer's vouchers and preimages before `expiry`. The margin is one redeem interval plus a landing slack of 120 seconds. When the margin starts, the lane's claim is final. The node starts a redeem sweep one second later. That sweep has about one redeem interval to start the redemption, and the landing slack to land it before `expiry`. So a diligent node does not hold a voucher it cannot redeem, and it controls its own exposure. This is the only time bound the contract enforces at redemption.

A short-TTL `expiry` retires a compromised key on its own. Only a capability from the owner or an issuer raises a registration, so the key cannot extend its expiry past the latest expiry signed for it ([Capability delegation](#capability-delegation)). Until then, the pool balance and the per-signer cap bound the loss. No on-chain action stops spending at once. `closePool` moves no funds, and `redeemMany` accepts capabilities and vouchers on a `Closing` pool until `disputeDeadline`. A voucher from an attacker looks like a voucher from a node that served real bytes, so the contract cannot refuse one without refusing the other.

**Key rotation.** The owner calls `setIssuer` for the new key and moves signing to it. The owner then calls `revokeIssuer` for the old key. Both keys sign until the old key's deadline. A capability that the old key signed before the revocation stays registrable until that deadline. Registered signers keep their `expiry`.

**Compromised issuer key.** The attacker can register signers at any cap up to the pool balance, before and after the revocation. The deadline only stops new registrations. A signer that the key registered earlier keeps its `expiry`. The owner takes these steps in this order:

1. Stop every process that calls `topUp` on the pool. A funded pool is what the attacker spends, and `topUp` is open to any caller. This step is off-chain and takes effect at once.
2. Call `revokeIssuer`. The key then registers nothing after its deadline.
3. Open a new pool, set a new issuer on it, and move signing to it.
4. Call `closePool` on the old pool. It stops `topUp` and refunds the balance that the attacker leaves after the dispute window. It does not stop spending during that window.

The loss is bounded by the pool balance and the caps of the registered signers. An owner limits the exposure in advance: a small pool balance, frequent top-ups, and capabilities with a small cap and a short `expiry`.

**Detection.** The owner keeps a record of every capability that it or its issuer signs. The contract emits no event for a registration. `PoolRedeemed` lists the signer and the new paid cumulative of each lane that paid. `getAuthorization` returns the cap, the expiry and the spent amount of a signer. A monitor flags a paying signer that is not in the record. It also flags a registered cap or expiry that is above the record. A small steady spend through a forged signer is visible this way, because the attacker must register a signer that the record does not hold. Without the record and the monitor, the owner sees only the falling pool balance.

**Compromised owner key.** The owner can close the pool and receive the refund. A compromised owner key loses the whole pool. A smart-account owner, for example a Safe, or a hardware wallet reduces this risk.

There is no per-key stop-serving signal. Vouchers under a refused key stay redeemable, so a node that ignores such a signal still gets paid. The owner gains from the refusal and the node loses revenue by it. So nodes have no reason to honor it, and the owner cannot depend on it.

The governance token (TOKEN) is not used for delivery payments. Its one protocol use is the participation burn: an operator's deposit pays a per-epoch burn for its declared capacity (see [ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)).

**Rate setting is entirely up to each node.** Nodes advertise their `rate_per_mb` in every signed `StreamResponse`, including the answer to a discovery open; the requester sees the rate before committing a voucher. The `FeeRouter` delivery floor prices vote weight and is not a quote gate. There is no governance ceiling. A requester that finds a rate too expensive refuses the response as local policy ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)), and the wire constant `MAX_RATE_PER_MB` bounds the field from above. This creates a market with natural arbitrage dynamics:

- Origin-backed nodes set a higher rate because they bear backend costs (storage + egress from their hidden backing store). They are the effective price ceiling for any blob they hold.
- A cache-only node that pays an origin-backed node to pull a blob can then serve that blob to many clients at a markup, recouping the origin cost across multiple deliveries.
- A node in a region where no peer has the content yet can charge a premium for that first delivery. Once it has the blob, other nearby nodes can pull from it at a competitive rate and compete for local clients.
- Nodes with cheaper bandwidth or better hardware can sustainably undercut others; nodes in high-demand regions can charge more and still win on latency.

The network self-balances with no central coordinator: profitable content gets replicated, competition drives prices down in well-served regions, and unpopular content stays at origin-backed node rates until demand justifies caching it.

**Origin backend economics:** The backing store choice directly affects an origin-backed node's viable rate. At the expected $0.01/GB market rate, an S3-backed node paying $0.09/GB egress loses money on every cache miss and must amortize origin pulls across a high cache-hit ratio (or price above market). Zero-egress backends — Cloudflare R2 ($0.00/GB), Backblaze B2 ($0.00/GB via Bandwidth Alliance partners), Wasabi ($0.00/GB) — keep origin-backed nodes profitable at or near market rates. High-egress backends imply higher `rate_per_mb`, which the market tolerates for content not yet cached elsewhere.

### Off-chain Voucher Rejections (Wire Encoding)

When a node rejects a payment proof off-chain — a `Voucher` or a `ChunkPreimage`, before any gas would be spent — the rejection is returned **in-band** mid-stream as a `StreamError` message carrying `VoucherRejected { reason }` (per [ADR 005 § Stream Lifecycle State Machine](005-protocol.md#stream-lifecycle-state-machine), this transitions the stream `Streaming → Failed` cleanly without a QUIC stream reset). Proof validation can only fire after at least one `Voucher` or `ChunkPreimage`, necessarily after `StreamResponse { ok: true }` — so payment rejections never use the initial-response error path that the open-time refusal classes (`NotFound`, `Declined`, `Unfunded`) take. Full reason enum and per-reason retry semantics: [ADR 005 § VoucherRejected semantics](005-protocol.md#voucherrejected-semantics).

Some reasons map to an on-chain redemption rejection the node avoids by rejecting early; others are the node's own off-chain ordering guards that on-chain would simply pay `0` (redemption is cumulative):

| `VoucherRejectReason` | Off-chain trigger | On-chain behaviour |
|---|---|---|
| `BadSignature` | Malformed signature bytes | redemption would reject the voucher as `InvalidVoucherSignature` (see [EIP-712 Voucher Signature](#eip-712-voucher-signature)) |
| `WrongSigner` | Signature recovers to an address other than the voucher's `signer` | redemption would reject the voucher as `InvalidVoucherSignature` when the recovered signer ≠ the voucher's `signer` |
| `WrongPool` | `voucher.pool_id` mismatch | EIP-712 domain binds the voucher to a specific `poolId`; off-pool vouchers authorize nothing |
| `WrongProvider` | `voucher.provider` names another node | redemption rebuilds the signed hash with `msg.sender`, so another node's voucher recovers the wrong signer and is rejected as `InvalidVoucherSignature`; a node cannot redeem another node's lane (see [Redemption and Close](#redemption-and-close)) |
| `AmountRegression` | `voucher.amount ≤` the signed anchor, and lane headroom does not pay the chunk the proof answers ([Concurrent Streams](#concurrent-streams)); a reveal that folds nothing is refused the same way; a stream whose proof budget is spent while the stream's credit does not cover its next frame ends with the same rejection | none on-chain (redemption pays `cumulative − paid`, so a stale voucher pays `0`) — keeps the node's own ledger consistent, and its bundle lets a trailing payer reseed |
| `BytesRegression` | `voucher.bytes_delivered <` the node's accepted cumulative bytes, or the same `amount` with different bytes | as for `AmountRegression`, on the byte axis |
| `SpendingCapExhausted` | the voucher would push the signer's paid total past `cap` | redemption caps `paid` at `cap − spent` from `authorized[poolId][signer]` — a fully-uncoverable voucher pays `0` and is skipped |
| `CapabilityExpired` | the signer's capability has passed its `expiry` | redemption gates on `expiry` from `authorized[poolId][signer]` — an expired capability pays `0` and is skipped |
| `PoolExhausted` | the pool's remaining deposit, minus the refundable floor `M`, can no longer fund the next chunk; or the pool is `Closing` or closed ([Mid-stream pool close re-check](#pool-solvency-and-the-refundable-floor-m)) | none on-chain — a node-side mid-stream solvency stop, not a voucher defect. On a closed pool, or past the dispute deadline, redemption rejects the pool's group as `PoolClosed`. The admit-time pool equivalent refuses as `Unfunded` |
| `SignerCapExhausted` | the signer's on-chain `cap − spent` headroom, shared across every provider, can no longer cover a serve floor ([Mid-stream signer cap re-check](#pool-solvency-and-the-refundable-floor-m)) | redemption caps `paid` at `cap − spent`, so further vouchers on this lane would pay ≈ `0`. The node stops the stream before it delivers bytes it cannot collect. The admit-time equivalent refuses as `Unfunded` ([Admission confirms the signer's registration](#pool-solvency-and-the-refundable-floor-m)) |
| `BadPreimage` | the released value does not hash to the lane's verified tip in `index − verified` steps | redemption rejects the voucher as `BadPreimage` — a preimage that does not reach `chainRoot` is caller error, not transient state |
| `ChainIndexZero` | `index == 0` on the wire — index 0 is the redeem-time settlement case and carries no chunk | none on-chain — `chainIndex = 0` is the *normal* settlement path and is never rejected. The index is a `u8` on the wire and a `uint8` extracted from `chainMeter` on-chain, so `index > MAX_CHAIN_LENGTH` cannot be encoded at either layer and needs no runtime check. The reserved span of the packed word is a different matter: redemption rejects the voucher as `ChainMeterReservedNonZero` on a non-zero byte there ([Voucher signatures are compact, and their signers are EOAs](#voucher-signatures-are-compact-and-their-signers-are-eoas)) |
| `UnanchoredPreimage` | a preimage arrived on a stream before that stream carried the epoch's `chain_root` voucher | none on-chain — the node cannot name the chain the reveal belongs to, so it cannot verify it (see [Concurrent Streams](#concurrent-streams)) |
| `ChunkPriceMismatch` | the voucher's `chunk_price` is not the node's quoted `rate_per_mb` (metering vouchers), or is non-zero on a sealed voucher | none on-chain — the contract settles whatever price the signer signed, so the node must refuse the under-priced voucher before it meters against it |
| `Underpaid` | the span the voucher adds over the node's accepted watermark pays below the quoted `rate_per_mb` | none on-chain — the contract settles whatever cumulative the signer signed, so the node refuses to credit the span before it delivers more (see [Voucher withholding](#voucher-withholding)) |
| `UnderFold` | the voucher names a `chain_root` other than the live one, is at or above the signed anchor, and its `amount` or `bytes_delivered` is less than the live claim: the signed anchor plus `verified_index` chunks. At exactly the anchor, only a voucher that opens a chain qualifies; a sealed one there is an `AmountRegression` | none on-chain — the contract settles whatever cumulative the signer signed. The node refuses the voucher because adopting the new root discards chunks it holds preimages for (see [Chain length and rollover](#chain-length-and-rollover)) |

Surfacing these reasons off-chain saves both parties the gas of a doomed on-chain submission and gives the payer enough detail to recover (refresh state and re-sign for `AmountRegression`, count the four funding reasons `SpendingCapExhausted`, `CapabilityExpired`, `PoolExhausted`, and `SignerCapExhausted` toward [funding recovery](#funding-recovery), resend the epoch's root voucher on that stream for `UnanchoredPreimage`, rebase once to the returned watermark for `Underpaid` and for a `BytesRegression` whose watermark is ahead of the payer on bytes, fold the returned frontier for `UnderFold`) instead of an opaque connection drop. A delegated signer — one issued a capped capability by a pool owner or issuer — usually holds no funds to `topUp` and cannot read its lane watermark from chain until a redemption records it, so the node attaches an authenticated watermark bundle to the regression rejections, to `SpendingCapExhausted`, to `Underpaid`, and to `UnderFold` for self-heal, and leaves a genuine shortfall to funding recovery (see [ADR 005 § `VoucherRejected` semantics](005-protocol.md#voucherrejected-semantics)). Riding in-band rather than via a QUIC stream reset preserves the reason for client retry logic without burning [ADR 013](013-schema-evolution.md#adr-013-schema-evolution) application-error-code numbers for the structured-response case.

## Consequences

### Positive

- One pool is opened once and reused. On-chain cost is one open plus occasional top-ups, independent of how many nodes it pays and how many signers it delegates — many clients collapse to one pool plus lazy per-`(signer, provider)` slots. A node serves on the first byte with no open round-trip on the fetch path.
- USDC denomination gives node operators predictable unit economics: delivery revenue covers infrastructure costs without exposure to TOKEN price movements
- The voucher is the payment receipt; the BLAKE3 hash is the delivery receipt. Together they provide mutual protection: the signer doesn't sign a voucher or release a preimage for bytes that fail hash verification; the node stops delivering if proofs stop arriving
- A meter tick costs one keccak instead of one secp256k1 signature. The payer signs once to open a 255-chunk chain and once to close it, so a multi-gigabyte transfer needs a handful of signatures rather than one per interval, and the node needs no acknowledgement, no round trip, and no durable write between chunks
- The meter is four times finer than the interval it replaces (1 MiB, not 4 MiB), which tightens the withholding bound at the same time as it removes the per-interval signature
- Maximum risk per chunk (1 MiB) is $0.00001 at market rate ($0.00001/MB) — negligible. At the ceiling rate ($0.001/MB), worst-case risk is $0.001 per chunk — small against the reserve `M` a node keeps against a pool
- One fungible deposit backs every node, versus one earmarked deposit per node — capital-efficient, and wallet-less signers (ephemeral keys the owner delegates a capped capability to) never touch the chain
- Market-driven rate setting means replication happens organically: profitable content gets cached by more nodes, driving prices down without any coordination protocol
- `PaymentPool` never reads `OperatorRegistry`, so participation never affects a redemption. The audit surface of each contract stays bounded.

### Negative

- Solvency is not a contract invariant. The per-signer cap gives isolation, not solvency; keeping `Σ spending ≤ deposit` on an oversubscribed pool relies on nodes reserving the refundable floor `M` (see [Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)) — honored by self-interest (a node serving past `M` risks stiffing itself), but node behavior, not a contract guarantee.
- The tail is structurally zero for bounded fan-out: the reserved `M` covers all in-flight vouchers. It reopens only past fan-out `N = M/t` — a bounded residual we accept (each node risks only its threshold `t`, and enlarging the tail costs the attacker real bandwidth); self-dealing is separately bounded by `M` and taxed by the protocol share.
- Revocation is future-only. Settlement of rendered service can never be voided, so revocation is a short-TTL `expiry`, not an on-chain switch that invalidates earned vouchers (see [Revocation](#revocation)).
- Close and reclaim finalize per `(signer, provider)` lane over the grace window rather than on one cumulative number — a sharding of the existing regular close.
- A released preimage is a **bearer proof**: it names no payee, so a payer that reuses one `chain_root` across lanes pays twice for one tick. The defence is a payer-side MUST — an independent, well-seeded random root per lane. Neither a node nor the contract can check it: the node sees one lane, and the contract never holds two vouchers together (see [Cross-lane preimage spend](#cross-lane-preimage-spend))
- The signed voucher carries two more fields (`chainRoot`, `chunkPrice`) and redemption carries two more parameters (`chainIndex`, `preimage`), but `chunkPrice` and `chainIndex` share one packed word, so a lane widens from 5 words to **8 / 256 B** rather than 9. On the common closing path every added byte is zero, so the addition compresses to almost nothing and a cooperative redemption stays near the baseline; the bounded walk is confined to mid-chain abandonment
- The meter cannot go finer than 1 MiB, because USDC's 6 decimals cannot price a smaller tick. The limit is the token, not the hash
- Clients must hold the payment token and the chain's native gas currency to use the network; this adds an onboarding step compared to a single-currency model. Gas abstraction is deferred to production (see [Deposit Economics](#deposit-economics)).
- Rate volatility: a node can quote a different rate on a later stream. The quote in each signed `StreamResponse` binds only the stream that carries it. The requester sees each quote before it pays, signs that price into each voucher, and refuses a quote above its own ceiling ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)). So a client is never deceived silently, but it can find a higher rate than an earlier answer stated and must go to another node
- USDC is issued by Circle, which can freeze specific addresses or blacklist the contract. This counterparty risk is accepted: the payment token is fixed to USDC at deployment and the protocol does not implement payment-token substitution

## Attack Vectors

### Client-side

#### Voucher withholding

A client takes bytes and does not pay for them.

The node sends a frame only when the stream's confirmed payment covers it ([Credit Window](#credit-window)), so a client that stops paying gets no more bytes. The client holds no unpaid byte at any point of a stream. A new stream, a fresh signer key, a new pool, and a reconnect all start with zero credit, so none of them gets a byte that it has not paid for. On a cache miss the node pays its upstream only up to the credit that the stream holds, so a client that leaves costs the node no USDC.

The node keeps no history against a client, and it needs none. A client that stalls or crashes mid-stream and reconnects opens a new stream on the same lane. The new stream sends no byte until its own first proof arrives. The old stream's unused credit stays with the node.

A request whose pool cannot cover one chunk is refused before the node signs a success `StreamResponse`. This is the seller-side pre-flight deposit guard of [ADR 037 § Implementation status](037-regional-proxy-warming.md#implementation-status), on the cache-miss path and on the direct-serve path.

What remains is the proof that does not redeem. A proof is a claim on a pool, and other nodes can drain the pool before this node redeems. [Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m) bounds that exposure to the redemption threshold `t` for each node.

The node checks that each voucher pays the quoted rate for the span it adds over the lane's accepted watermark. The check is exact and has no tolerance. The payer prices each span as `ceil(bytes × rate_per_mb / 1 MiB)`, so an honest voucher never pays less than the quote. A voucher that pays less gets `Underpaid`. The node credits nothing for the span and ends the stream. The rejection carries the lane's accepted watermark. An honest payer gets `Underpaid` only when its own watermark has run ahead of the node's: it signed vouchers that the node never accepted, and it recorded them as paid. The payer verifies the watermark against its own signature, rebases its lane to it once, and resumes. The rebase costs the payer nothing, because redemption pays the highest cumulative the node holds. Without the watermark, the lane stays blocked: every later voucher measures its span from a watermark the payer does not have.

For a funding or authorization fault, a node rejects a voucher for one of three distinct reasons, and reports which one. `PoolExhausted` means the pool's on-chain remaining balance cannot cover the stream mid-flight; the node signals this only mid-stream, after it has already accepted the stream (see [Off-chain Voucher Rejections](#off-chain-voucher-rejections-wire-encoding)). `SpendingCapExhausted` means the signer's delegated cap is used up. `CapabilityExpired` means the signer's capability has passed its `expiry`. Each acts as `Unfunded` from that node, and the client recovers through [Funding recovery](#funding-recovery). An open-time funding refusal splits by audience. To a requester without that proof it stays the wire-level `NotFound` used for any request the node cannot serve now, so that requester cannot distinguish "no such content" from "this pool cannot pay," which is the anti-enumeration property this ADR relies on elsewhere. To a proven requester (a request that passed the lane-ownership proof: it holds a lane on this node or presents a verified capability) the node answers `Unfunded`, so the client recovers rather than dead-ending on an ambiguous miss (see [A funding refusal names its class to the proven requester only](#pool-solvency-and-the-refundable-floor-m)). The requester learns only an inequality bound on `M`, which it already reads `remaining` to approximate, so the carve-out leaks nothing that an unproven requester could use. `PoolExhausted` is the one reason that necessarily surfaces mid-stream and post-auth, because only a live stream can drain a pool below its floor while service is already underway.

#### Owner reclaims before a node redeems

There is no stale-close vector: the owner submits no vouchers on any node's behalf, so a close cannot understate a node's earnings. The only residual is timing — the owner closes the pool and reclaims the remainder before a node redeems its outstanding vouchers.

The grace window covers this if the node is online: `closePool` starts a window (`disputeWindow`, 48 hours in the reference deployment, sized above the chain's censorship window; see [L2 sequencer censorship](#l2-sequencer-censorship) below) during which any node may still redeem, and only after the window does `reclaim` return the remainder to the owner. **Node defenses:**

1. **Periodic redeem sweep.** A node redeems its outstanding vouchers on a fixed interval, capped well inside the grace window (at most 6 hours against the 48-hour floor), so a pool that closes between sweeps is still swept — many times over — before the owner can `reclaim`. The sweep's cadence needs no close event: any interval short of the window is sufficient, and the shorter default keeps earnings flowing regardless of closes. It does fold `PoolCloseInitiated` into its solvency view. The view holds only the pools whose events the node has folded or whose state it has read, so before the sweep submits a lane on a pool the view does not hold, it reads that pool once. It does not submit the lane when the read fails or shows the pool absent or `Closed`. When a pool is `Closing`, the sweep skips a lane whose pool is drained. It also skips a lane whose dispute deadline falls within the landing slack, because a `redeemMany` that lands after the deadline reverts as `PoolClosed`, and the revert takes the whole batch down. The sweep also skips a lane whose capability has expired or expires within the landing slack. The contract pays 0 for an expired capability, so that redemption would only spend gas. A node does not force sub-threshold dust through the sweep — a lane that never earned enough to justify its own redemption gas is left for the owner to reclaim rather than redeemed at a loss.
2. **Expiry margin.** A node stops accepting a signer's vouchers and preimages when the capability's `expiry` is less than one redeem interval plus the landing slack away. Inside the margin, the node rejects the proof with `CapabilityExpired`. So a lane takes no voucher after the margin starts, and it is idle half a redeem interval later at the latest ([Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)). The node sweeps an idle lane when it turns idle. It does not wait for the next periodic sweep. The sweep then has half a redeem interval to start the redemption and the landing slack to land it. A node that restarts counts every lane as idle and sweeps one idle period after start. So the node holds redeemable vouchers with time to redeem them. An idle lane below the idle floor costs more gas than it pays, so the node does not redeem it alone. It still redeems in a batch that clears the threshold. A value that stays below both floors until the capability expires pays the node nothing. So a pool owner can take less than the idle floor for each capability at each node, and a fresh signer key repeats it ([#2836](https://github.com/decdn/decdn/issues/2836)). This amount is near the gas that a redemption of that value spends. This is the same discipline that makes expiry-based revocation safe (see [Revocation](#revocation)).

A node offline for the full grace window forfeits its unredeemed vouchers; this is a node-operations responsibility, not a protocol gap.

#### Discovery-open load

A client sends discovery opens to many nodes at high frequency to map the network or exhaust node resources without ever paying.

Per-NodeId rate limiting alone is bypassable: clients are not registered, NodeIds are free to rotate, and iroh connection setup is cheap. A discovery open is an ordinary `cdn/client/v1` stream, so the request rate limit in [ADR 005 § Request rate limiting](005-protocol.md#request-rate-limiting) bounds it: per-peer (NodeId) plus a global node cap, applied before the node reads the request or signs an answer. The global cap binds a client that rotates `NodeId`. The node keys no layer on the client IP: a relay-routed connection carries no client IP, so such a layer binds no attacker. More bounds limit the work of one open. The node answers a miss at once and does no upstream work unless the request sets `pull_through` ([ADR 005 § Pull-through](005-protocol.md#pull-through)). It runs no chain read and takes no pin for an open until the first voucher arrives ([ADR 005 § Admission](005-protocol.md#admission)). An unpaid stream ends about 2 s after its answer, and a connection on which no proof has credited the lane closes a few seconds after its last stream ([ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams)).

**Note:** Discovery answers are public information (see [ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). The concern here is resource exhaustion from bulk opens, not information leakage — content availability and pricing are in every signed `StreamResponse` by design.

#### Pool oversubscription (one deposit backs many nodes)

One deposit deliberately backs vouchers to many nodes — that is the point of the pool. So the owner (or its signers) can commit more voucher value than the deposit covers, and a node that serves against an over-committed, drained pool is paid less than its voucher.

This is bounded, not a double-spend hole:

- **The contract never overpays.** Redemption pays `min(desired, capRoom, remaining)`, so the pool never goes negative; the sum of all payouts never exceeds the deposit. A drained pool pays partially and the remainder stays claimable after a top-up, so the node is not forced to forfeit a voucher to a transient drain.
- **The per-signer cap isolates signers.** No signer can commit past its `cap`, so one compromised or greedy signer cannot drain the whole pool.
- **The node bounds its own exposure.** A node stops serving a pool once its remaining balance reaches the reserved floor `M`, which covers all outstanding in-flight vouchers, so the tail is zero (see [Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)).
- **Self-dealing is taxed, not free.** An owner that redeems to its own node still pays the protocol share on every cycle ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) owns the wash-trading economics), and the deposit is un-yankable until the grace window or `expiry`, so it cannot be pulled ahead of a redemption.

### Node-side

#### Data withholding

A node takes payment and does not deliver the bytes that the payment covers. This is the payer's exposure, and the [credit window](#credit-window) is its bound.

The loss is the credit that the stream holds: at most one credit window for each stream, and one chunk plus one chunk group on a node that the payer has not used. The payer sets the window, so the bound holds for any software that the node runs. A node takes the loss from one payer once. The payer records the write-off against the node's operator address, and `loss_weight` cancels the window that the node had earned. A new NodeId under the same operator address starts with the same record, and a new operator address needs a new bond ([ADR 026](026-tokenomics.md#adr-026-tokenomics)).

The theft pays the node little. At a first contact, one chunk is worth less than the gas that redeems its lane. In the middle of a stream, the node earns the same USDC when it delivers the bytes, and it keeps the payer. A node gains from the theft only when it cannot deliver or when it leaves the network. The sum of the windows that all payers hold at a node is what an exit takes, so `pay_ahead_cap` stays small in USDC.

Non-delivery is not provable on-chain ([Content withholding](#content-withholding)). The payer's signature authenticates what it paid, and nothing authenticates what the node delivered. The payer therefore treats a credit that a node denies as a write-off and resumes from `byte_offset` on a different node.

A disconnect is not a theft. A network attacker that cuts a connection after a payment strands the unused credit of each stream on the connection, at most one window for each stream. The payer cannot tell a cut from a node that stops, so it books the cut as a failed delivery and writes off what each stream paid and did not receive verified ([Credit Window](#credit-window)). Credit does not carry to a new stream, so the payer pays again for the bytes that it resumes.

#### Cross-lane preimage spend

A signer reuses one `chain_root` across two providers. Every preimage it releases to node A is then a valid extension of node B's voucher, so B claims chunks it never delivered.

**The payer causes it, and the payer pays for it.** A preimage is a bearer proof: it names no payee, and its binding comes entirely from the voucher whose root it satisfies. Under a shared root, A hands preimage `k` to B, and B redeems at index `k` having delivered a fraction of those chunks. The signer pays for chunks it never received, bounded only by `MAX_CHAIN_LENGTH × chunk_price` per extra lane and ultimately by its own `cap`. This takes the signer's exposure past its [credit window](#credit-window).

**No node can see it, and the contract cannot either.** A node sees only its own lane and cannot know another voucher shares its root. The contract never holds two vouchers together, so both claims are valid under their own signatures. The defence is therefore structural and payer-side: every chain opens on its own random seed, so a preimage's bearer scope is exactly the one node already entitled to it ([One chain per lane](#one-chain-per-lane)).

**There is no node-side backstop, by design.** A node that accepts a reused root is the party the reuse *pays*, so a rejection rule protects nobody who would choose to run it — and enforcing it needs an unbounded, never-expiring set of every root the node has ever seen. The protocol therefore states no such rule and defines no reject reason for it. The payer's seed derivation is the whole defence, which is honest about where the loss falls: on the payer.

**The reverse direction is not an attack.** Presenting one node's voucher at another node achieves nothing. The root is a signed field of a voucher that names `provider`, and the contract rebuilds the hash with `msg.sender`, so a node holding a voucher that names someone else recovers the wrong signer. It rejects the stream with `WrongProvider` rather than serving.

#### Corrupted delivery

Node serves bytes that don't match the advertised BLAKE3 hash.

Absorbed at the wire by progressive BLAKE3 verification at the client (mandatory in `cdn/client/v1` per [ADR 002](002-content-addressing.md#adr-002-content-addressing) and [ADR 005](005-protocol.md#adr-005-wire-protocol)). The client verifies each chunk group as it arrives and stops paying at the first group that does not verify. It drops the connection and requests the blob from a different node. The client's loss is the credit that the stream holds at that moment, at most one [credit window](#credit-window), and it is the same loss as in [Data withholding](#data-withholding). The client writes the credit off against the node.

Content corruption needs no on-chain machinery. The bound is mechanical and local: the payer's window caps what a corrupt stream costs it, and the write-off shrinks the window that the node gets next. The protocol coordinates neither side.

#### Rate bait-and-switch

Node quotes a low rate in a discovery answer, then asks a higher price for the bytes.

**Resolved: self-enforced by the voucher price.** The client protects itself by signing the price into each voucher. The quote that the client pays is the `rate_per_mb` of the signed answer on the stream that it pays on, and the client sees it before it pays anything. The client refuses a quote above its own `max_rate_per_mb`. Each voucher carries `chunk_price`, and the node refuses a voucher whose `chunk_price` is not its quote (`ChunkPriceMismatch`) or that pays below its quote (`Underpaid`) ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)). A node that wants more money than its quote cannot get it from that stream. Each lane has a rate ceiling: the node's first verified quote in the fetch. A node that quotes more on a later stream shows that rate before the client pays. The lane refuses that stream unpaid, the node leaves the fetch, and the client goes to another node. A higher rate never prices the bytes that the client verified before.

#### Redemption front-running

A node monitors the mempool and front-runs an owner's close with its own redemption.

Not an attack. A node redeeming its latest voucher before the owner reclaims is the intended happy path — redemption is provider-only and pays only up to the voucher the signer signed. Fabricating a higher voucher requires forging the signer's signature, which is cryptographically infeasible, and the per-signer cap bounds the total either way.

#### Third-party forced close (DoS)

A third party tries to force a pool from `Open` to `Closing` to disrupt it, or redeems a lane it does not own.

**Resolved by access control.** `closePool` is owner-only, so a third party cannot start the grace window. redemption rebuilds the signed voucher hash with `msg.sender`, so a node can only redeem vouchers naming it — a third party cannot redeem another node's lane even holding the voucher. On-path voucher interception is mitigated by QUIC transport (TLS 1.3); it does not address endpoint compromise.

#### Redemption while the pool is Open (no dispute window)

A node redeems accrued funds while the pool is still `Open`. This is the ordinary settlement path, not an attack.

**Safe by construction.**

- **No dispute window is needed because there is nothing to dispute.** Redemption pays a **signed** cumulative voucher from a capped signer, verified against the authorized `signer` for the pool. The node can never draw more than the signer committed, never past the signer's `cap`, and never past the pool balance. A stale lower voucher simply pays `0` (it is already covered by the lane's paid cumulative). No counterparty submits a competing number, so there is nothing an offline party would need a window to counter.
- **Residual: the signing key is the blast radius, capped.** A compromised signer key can authorize claims up to its `spending_cap`, redeemable with no window to intervene. The cap and the pool balance bound the loss. A short-TTL `expiry` retires the key. Only a capability from the owner or an issuer raises a registration, so the key cannot extend its own expiry (see [Capability delegation](#capability-delegation) and [Revocation](#revocation)). Delegating capped, expiring capabilities confines the loss to one signer's cap rather than the owner's whole balance.
- **No regression or double-spend.** The lane watermark tracks cumulative **paid** amount and only increases, as do `spent` / `totalRedeemed`. Redemption pays `cumulative − paid`, so re-submitting a voucher pays only what is still owed and an already-paid voucher pays `0`; `pending` is purely additive, so each paid byte and USDC unit is counted exactly once across a lane's redemptions.
- **Owner-refund safety.** The owner reclaim is always `deposit − totalRedeemed ≥ 0`. Redemptions never trap owner funds or pay out more than the deposit.
- **Governance-weight timing.** The `FeeRouter` stamps bytes into `bytesPerEpoch` in the epoch each sweep arrives. A node's choice of *when* to redeem and sweep shifts epoch attribution slightly, the total served-bytes count is unchanged, and the count reflects only USDC-backed bytes. It introduces no new wash-trading or vote-weight vector ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight); [ADR 016 § wash-trading](016-contract-interactions.md#tunable-economics)).

### Network-level

#### Eclipse attack

Attacker surrounds a client with malicious nodes so all discovery answers come from nodes under attacker control.

BLAKE3 verification catches data corruption regardless of node-set composition; the remaining DoS variant (attacker-controlled peer set refuses to serve) is resolved in [ADR 012 § Bootstrap and Trust Model](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model): production uses multi-source bootstrap (on-chain registry + hardcoded DNS seeds) so an attacker must compromise both to fully eclipse a client; minimum honest-peer diversity is a supplementary client-side policy.

#### Sybil nodes

Attacker funds many cheap participating nodes to dominate discovery answers for popular content, controlling pricing in a region.

Each identity pays the burn for at least its floor capacity in every epoch it participates ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)). A fleet of `n` identities burns at least `n × minDeclaredMbps × rate` TOKEN per epoch, so its cost grows with its size and with time. The USDC value of that cost follows TOKEN's price. The unified selection score `rate_per_mb × rtt_ms × (1 / max(reputation, 0.1)²)` (see [ADR 001](001-network.md#node-selection-algorithm)) also helps: a sybil fleet must be real hardware in the right geography, competitively priced, and build reputation over time. These defenses apply:

- **Governance prices identities.** Governance steps `k` to keep the seat cost near its target as TOKEN's price moves ([ADR 042 § k](042-participation-and-capacity-burn.md#k)). It can also raise `minDeclaredMbps` within [100, 1000] Mbps. A raise prices new identities higher and leaves participating operators unchanged.
- **Reputation as a second filter.** New nodes (low reputation, few settled pools) are deprioritised in client selection even if their `rate_per_mb × rtt_ms × (1 / max(reputation, 0.1)²)` score is competitive. A sybil fleet takes time to build reputation, limiting its effectiveness during that window.

#### Rate-fixing cartel

Colluding nodes in a region hold rates artificially high.

Origin-backed nodes set the effective price ceiling for any blob. Clients can always open streams on origin-backed nodes directly and pay their rates as a guaranteed fallback. Any node outside the cartel that undercuts wins all local traffic — the incentive to defect is strong. New entrants can join the cache-only role permissionlessly by funding a deposit; the origin role for content in registered namespaces requires `OriginAssignment` membership ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)), but cache-only competition is sufficient to discipline the rate cartel because cache delivery is interchangeable with origin delivery from the requester's perspective.

#### Content withholding

A node participates, answers discovery opens with `ok: true`, but refuses to serve. It collects credibility in clients' registry-derived node views and delivers nothing.

**Withholding is not an offense.** Operators may legitimately take content offline for maintenance, migration, or business reasons, and a penalty for availability creates perverse incentives. The protocol does not guarantee availability; publishers who want fault tolerance opt into it by seating multiple operators, and the network deprioritizes flaky nodes through reputation:

- **Publisher-chosen operator sets.** Content owners hold a publisher identity ([ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces)). Governance vets the publisher wallet once via the standard timelock path, and the vetted publisher then seats origin operators per namespace itself ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)). Set size is the publisher's call — a single trusted operator works for hobbyist publishers, multi-operator sets defuse single-point withholding for publishers who want it. Content served under namespace 0 has no authorized origins — it is served best-effort from cache/DHT only ([ADR 002 § Namespace 0](002-content-addressing.md#namespace-0)).
- **Reputation fast-path.** Nodes that answer `ok: true` but fail to deliver accumulate reputation penalties at a steeper rate. A node with consistently poor availability is deprioritized in provider selection and loses delivery revenue. Publishers may use the reputation signal as input when seating or unseating operators for their namespace.

Note: the stream pin ([ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams)) addresses a related but distinct problem. Withholding is a node that has the blob but refuses to serve it (behavioral — handled by reputation). The pin addresses a paid stream that could lose its blob to cache pressure (mechanical — the node does not capacity-evict a blob from the first voucher of a stream to its end). Before the first voucher, the node holds no pin. A blob lost in that short window ends the stream before any `ChunkData`, and the requester goes to another holder.

#### Replay attack on vouchers

Attacker intercepts a signed voucher and attempts to replay it against a different pool, a different node, or after redemption.

EIP-712 typed data over `{poolId, signer, provider, amount, bytesDelivered, chainRoot, chunkPrice}` binds the voucher to a specific pool, signer, and payee. `provider` is what stops one node from redeeming a voucher meant for another: it is signed but not sent, and the contract substitutes `msg.sender` when it rebuilds the hash. The EIP-712 domain separator (see [EIP-712 Voucher Signature](#eip-712-voucher-signature)) further binds each voucher to a specific chain and contract deployment, preventing replay across different chains, contract upgrades, or test vs production environments. The contract settles in a single token fixed at deployment, so a voucher can only ever pay in that token — cross-token replay does not arise, and the voucher carries no token field. Resubmission after redemption is neutralized by the cumulative accounting: redemption pays `claimed − paid`, so an already-redeemed voucher — at any chain index it has already been paid for — pays `0` and moves no funds. A released preimage is a bearer proof and carries no binding of its own, but it is worth nothing outside the lane whose voucher names its root, and reusing one root across lanes is the payer-side failure analysed in [Cross-lane preimage spend](#cross-lane-preimage-spend).

#### Off-chain voucher state persistence

The on-chain protections in [Replay attack on vouchers](#replay-attack-on-vouchers) constrain only what the contract accepts at redemption. They do not prevent the **delivering node** from re-delivering bytes off-chain for a voucher it already honoured: a node holding voucher state only in memory will, after restart, re-accept any earlier (lower-cumulative) voucher the signer (or any wire observer) resubmits and serve the bytes again.

A node holds each lane's voucher watermark in memory. The watermark is `(last_amount, last_bytes_delivered, chain_root, verified_index, tip)`, tracked per `(poolId, signer, provider)` lane. The last three fields are the chain state: the root the lane is currently metering against, the deepest index the node has verified under it, and the **preimage bytes** at that index. Storing `tip` is what makes the frontier redeemable — only the payer can produce a value at a given depth, so a node that kept the index alone would hold an unprovable claim after a restart, in exactly the abandonment case the chain exists to cover. Per-stream anchors ([Concurrent Streams](#concurrent-streams)) are in-memory only; a restart drops the streams, and the durable record keeps the strongest claim's chain state. The node MUST advance a lane's watermark as soon as it accepts a voucher or a preimage for that lane, before it delivers any further bytes for the lane. A lane that the node loads from disk starts with every paid byte claimed, so no stream draws a payment from before the load ([Credit Window](#credit-window)). An absent entry is semantically identical to a never-seen lane (`last_amount == 0`). A record exists once the node registers the lane from a verified capability, before the lane's first voucher. The node drops an entry after it redeems the lane's full cumulative and observes the redemption on-chain, when the lane's pool is `Closed`, or when the entry belongs to another `PaymentPool` deployment (see below). The node also drops an entry that has no voucher when its registration is older than a fixed age. An entry that the node loads at a restart with no voucher counts as old. Such an entry holds no claim. A pool owner can sign a new signer for each request, so without this drop the store grows without bound. The node keeps an entry while a stream uses it. A later request that presents its capability again registers the lane again.

The node mirrors the in-memory watermark to disk on a background timer, at a configurable interval. A crash between two flushes loses at most one flush interval's advance of the **frontier** — the un-redeemed watermark growth since the node's last on-chain redemption of that lane. Frontier loss is safe. Losing chain state loses at most the chunks metered since the lane's last signature: the node forfeits value it had already earned, which is the safe direction, and the payer's next voucher folds that frontier back into a signed `amount` on the next rollover or close. An honest signer's next voucher carries a higher cumulative than the node's stale on-disk watermark, so the node resumes forward from that voucher and re-serves nothing for free. A replay of the lost vouchers is still redeemable on-chain, because the on-chain cumulative accounting never lost anything; re-accepting and re-serving a replayed voucher still earns the node payment when it redeems.

The node MUST flush the store to disk before every on-chain redemption. This floors the **redeemed** watermark: after a crash, the on-disk cumulative is at least the value the node already submitted for redemption, so the node never re-serves already-redeemed bytes for free.

A failed background flush is a metric, not a voucher-acceptance failure. The node keeps the unflushed state buffered and retries the flush on the next tick; it does not reject the voucher that triggered the write and does not stop delivering.

A separate, rarer fault can occur when the node tries to advance the in-memory watermark itself. This fault (a rare internal error) MUST NOT deliver any further bytes for that voucher: the node aborts the stream cleanly instead, with no in-band voucher-rejection reason — the `AmountRegression` / `SpendingCapExhausted` codes are NOT appropriate substitutes, since they would tell the signer to refresh state or ask for more headroom when in fact the same voucher should be retried unchanged. The client resends the same voucher on a fresh stream rather than treating the clean abort as a permanent failure.

No positive voucher acknowledgement travels the wire. Voucher acceptance is implicit: the node's continued delivery is the acknowledgement. Only a rejection is signalled.

The voucher state binds to one `PaymentPool` deployment: the `(chainId, verifyingContract)` pair of the voucher domain. `poolId = keccak256(owner, ownerPoolNonce)` names neither the chain nor the contract. A redeploy restarts every owner's nonce. A pool id therefore repeats across deployments. Every key in the store starts with the deployment: each lane entry, each sent `redeemMany` hash, and each settlement-ledger row. Rows of several deployments share the store and do not collide. A lane of one deployment never takes over a payer's lane on another, and the node never redeems one deployment's signatures against another contract. When the node stops accepting a pool, the rows of that pool stay in the store. They come back into use if the pool is accepted again.

Storage backend and trait shape are implementation concerns; the Rust implementation exposes a `PoolStateStore` seam in `crates/incentive` with a `redb`-backed persistent implementation in `crates/node`. The protocol fixes only the frontier/redeemed durability split above.

## Contract Interfaces

### PaymentPool

The `PaymentPool` contract holds payment-token pools. The payment token is USDC; its address is fixed at deployment as an immutable constructor argument. A pool is one funded deposit that backs vouchers from many capped signers to many nodes. A two-dimensional sharded register records per-signer authorization and per-`(signer, provider)` redemption watermarks.

**Pool state:**

```solidity
struct Pool {                 // two slots
    address owner;            // funder: deposits, receives the reclaim, owns the poolNonce sequence
    uint8   status;           // 0 = Open, 1 = Closing (grace window active), 2 = Closed
    uint64  disputeDeadline;  // set when close is initiated; fixed for the grace window
    uint64  deposit;          // total escrowed, USDC base units (6 decimals)
    uint64  totalRedeemed;    // cumulative USDC paid out across all lanes; remaining = deposit − totalRedeemed
}

struct Authorization {        // authorized[poolId][signer] — one slot
    uint64  cap;              // per-signer spending cap, from the owner- or issuer-signed capability
    uint64  expiry;           // capability expiry; gates redemption
    uint64  spent;            // cumulative USDC actually paid on this signer's behalf across all providers
}

struct Lane {                 // watermark[poolId][signer][provider] — one slot
    uint64 amount;           // cumulative USDC actually paid on this lane (monotone)
    uint64 bytesDelivered;   // cumulative bytes actually paid on this lane (monotone)
}

// Set on redemption for the signer (owner or issuer signature verified there).
mapping(bytes32 => mapping(address => Authorization)) public authorized;
// Per (pool, signer, node) redemption lane.
mapping(bytes32 => mapping(address => mapping(address => Lane))) public watermark;
```

The chain adds no storage. `chainRoot`, `chainIndex`, and `preimage` are calldata the contract resolves and discards; only the paid watermark persists, so a lane still occupies one slot and no chain state is ever stored on-chain.

`claimed` and `claimedBytes` are the exception to the width argument below. Both are *derived* from calldata (`cumulative + chainIndex × chunkPrice`), not read from a signed `uint64`, so neither is bounded by construction. Resolution happens in `uint256` and the claim is bounded by an explicit check rather than by the field width. Redemption rejects the voucher as `ClaimOverflow` when either derived value does not fit `uint64`.

**Every USDC counter and both lane watermarks are `uint64`.** At USDC's six decimals that ceiling is about $18.4 trillion, roughly four hundred times the token's entire supply, and 18.4 exabytes for a byte count — so the width bounds nothing a real pool reaches, while each struct fits in a single storage slot. The values are bounded by construction rather than by a check: `spent <= cap`, `totalRedeemed <= deposit`, and both watermarks only ever advance toward a presented `uint64` cumulative — with the derived `claimed` / `claimedBytes` pair the one exception noted above, which is checked rather than constructed. The EIP-712 typehashes still declare `uint256`, because a narrower field hashes to the same 32-byte word — so the widths change no signature a client produces.

Both register mappings are written lazily on first touch, so an inactive `(signer, provider)` pair costs no storage. The pool header carries no per-payee or per-signer field — those live in the register. "The lane watermark" refers to `watermark[poolId][signer][provider]`, whose `.amount` and `.bytesDelivered` are the cumulative USDC and bytes **paid** on the lane and advance monotonically. Vouchers carry no nonce — on-chain redemption is purely cumulative (see [Voucher ordering](#voucher-ordering)).

**Roles.**

- **`owner` — the funder.** Transfers the deposit in, receives the `deposit − totalRedeemed` reclaim, owns the `poolNonce` sequence the `poolId` derives from, is the only address that may `setIssuer`, `revokeIssuer` and `closePool`, and signs capabilities.
- **`issuer` — a delegated capability authority.** Named by the owner with `setIssuer`. Signs capabilities for the pool and nothing else, until `issuerValidUntil[poolId][issuer]`.
- **`signer` — a delegated voucher authority.** Authorized by a capability from the owner or an issuer, up to `cap` until `expiry`. Node-agnostic: one capability spends at every node. The owner can sign vouchers itself, as a node does on its upstream pulls. A client authorizes a key that it derives for each data dir ([ADR 012 § Ethereum Key](012-client.md#ethereum-key-secp256k1)). An owner can also delegate many capped signers.
- **`provider` — a delivering node.** The payee named in the voucher's signed payload, the only address that can redeem it (the contract rebuilds the hash with `msg.sender`), and the recipient of the operator share.

There is no pinned per-channel `voucherSigner`. Signers are authorized off-chain by capability and registered lazily on first redemption. Because a capability carries a `spending_cap` and an `expiry`, a compromised or delegated signer is bounded by its cap and retired by its expiry — the revocation an immutable pin could not give (see [Revocation](#revocation)).

**Pool ID:** `poolId = keccak256(abi.encodePacked(owner, poolNonce))` where `poolNonce` is a monotone per-owner counter stored as `ownerPoolNonce[msg.sender]`. Neither `provider` nor `signer` is an input — a pool is bound to no payee and no signer. **Ordering:** `openPool` reads the current nonce, computes `poolId`, then increments. The owner pre-computes the next `poolId` off-chain by reading `ownerPoolNonce[owner]` before opening.

> **Terminology:** `poolNonce` (the pool creation counter) is distinct from the voucher `nonce` (the monotone per-lane sequence number in EIP-712 voucher signatures). The former identifies pools; the latter orders vouchers within a `(signer, provider)` lane.

| Group | Function | Purpose |
| --- | --- | --- |
| Nonce | `ownerPoolNonce(owner) → uint256` | Per-owner monotone counter used in `poolId` derivation. |
| Lifecycle | `openPool(deposit) → poolId` | Open a pool; derives `poolId` from the current `ownerPoolNonce[msg.sender]` then increments it; escrows `deposit`, whose credited amount must meet `minDeposit` ([Minimum deposit](#minimum-deposit)); emits `PoolOpened`. Names no provider and no signer. |
| Lifecycle | `topUp(poolId, additionalDeposit)` | Add funds to an open pool. Any caller may top up; `reclaim` refunds the unspent rest to the owner. |
| Issuers | `setIssuer(poolId, issuer)` | Owner-only: make `issuer` an active capability signer (`issuerValidUntil = type(uint64).max`); emits `IssuerSet`. Also re-activates a revoked issuer. |
| Issuers | `revokeIssuer(poolId, issuer)` | Owner-only: set an active issuer's `issuerValidUntil` to `block.timestamp + disputeWindow`; emits `IssuerRevoked`. Reverts `IssuerNotActive` on a key that is not active. |
| Lifecycle | `redeemMany(batches[])` | The sole redemption entry point; a single lane is a one-pool batch of one. Per `{poolId, capabilities[], vouchers[]}` group: gate the pool's status once, register each capability (each field keeps the larger value; a capability that raises neither is a no-op), then redeem each voucher for `msg.sender`, paying `min(desired, capRoom, remaining)` — the still-unpaid portion, capped by the signer's remaining cap and the pool balance still unclaimed by earlier vouchers in the same group. The two arrays are independent: a node registers the signers it needs and redeems all its lanes in one transaction, and a skipped voucher never affects a registration. **Skip** (do not revert) any voucher that would pay `0` — drained pool, stale/already-paid voucher, expired capability, cap reached, or a signer neither registered nor present in `capabilities`. Each voucher resolves its claim first: `claimed = cumulative + chainIndex × chunkPrice` after a bounded walk verifies `preimage` against `chainRoot` ([Chain walk and redemption cost](#chain-walk-and-redemption-cost)). **Rejects** (skips with no state written, and reports in one `ClaimsRejected`) a closed pool's group, a capability signed by neither the owner nor a key the owner ever made an issuer, a bad voucher signature (which is also how a voucher signed for another node surfaces), `BadPreimage`, `ChainMeterReservedNonZero`, and `ClaimOverflow` ([Redemption and Close](#redemption-and-close)). Pays `msg.sender` `operatorBps` of the batch total in the same transaction and accrues the rest in `pending[msg.sender]`. Returns the total paid. No dispute window. See [Redemption and Close](#redemption-and-close). |
| Lifecycle | `sweep(operators[])` | Permissionless. Takes 1 to `MAX_SWEEP_BATCH` (32) operators. Skips an operator with no pending share. Requires a non-zero batch total. Resets each swept `pending[operator]`, then burns the total through CCTP V2 in one transfer and carries one `(operator, bytes, usdc)` entry per swept operator as hook data. See [FeeRouter Integration](#feerouter-integration). |
| Lifecycle | `closePool(poolId)` | Owner-only: start the grace window so nodes may redeem outstanding vouchers before reclaim; sets status `Closing`; emits `PoolCloseInitiated`. |
| Lifecycle | `reclaim(poolId)` | After the grace window: transfer `deposit − totalRedeemed` to the owner; sets status `Closed`; emits `PoolReclaimed`. Callable by anyone; the refund always goes to `owner`. |
| View | `getPool(poolId) → Pool` | Read the on-chain `Pool` struct. |
| View | `getAuthorization(poolId, signer) → Authorization` | Read a signer's `{cap, expiry, spent}`, so a later node confirms a signer and its cap without holding the capability. |
| View | `issuerValidUntil(poolId, issuer) → uint64` | The last second `issuer` may sign capabilities: `type(uint64).max` while active, `0` if never set. |
| View | `isIssuer(poolId, issuer) → bool` | `block.timestamp <= issuerValidUntil[poolId][issuer]`. |
| View | `getIssuers(poolIds[], issuers[]) → uint64[]` | One `issuerValidUntil` read per pair, so a node confirms many issuers in one call. |
| View | `pending(operator) → (bytes, usdc)` | The served bytes and the unswept protocol-share USDC accrued for `operator`. |
| View | `minDeposit() → uint64` | The immutable minimum credited `openPool` deposit in payment-token base units; `0` = dormant ([Minimum deposit](#minimum-deposit)). |

`PaymentPool` has no governance and no setter. Every parameter is an immutable constructor argument. The operator share is the immutable `operatorBps`. The rest is the service fee, which the governance-chain `FeeRouter` pays to the fee recipient ([ADR 026 § Fee split](026-tokenomics.md#fee-split)).

> **Reentrancy protection:** All state-mutating functions that perform external calls (ERC-20 transfers, CCTP burns) — `openPool`, `topUp`, `redeemMany`, `reclaim`, `sweep` — MUST use `nonReentrant` guards and follow checks-effects-interactions. `redeemMany` commits *every* entry's effects (lane watermark, `spent`, `totalRedeemed`, `pending`) before its one operator `safeTransfer`.

**`topUp` behavior:** `topUp(poolId, additionalDeposit)` adds funds to an open pool:

- **Status precondition:** MUST require status `Open` (reverts on `Closing` or `Closed`).
- **Caller:** owner only (`require(msg.sender == pool.owner)`).
- **Effects:** Transfers `additionalDeposit` from `msg.sender` to the contract via `safeTransferFrom`. Updates `pool.deposit += additionalDeposit`.
- **Modifiers:** `nonReentrant`.
- **Emits:** `PoolToppedUp(poolId, additionalDeposit, newDeposit)`.

**Redemption behavior:** `redeemMany(batches[])` pays a node against monotone vouchers **while the pool is `Open` or in the grace window**. It is safe without a dispute window because a voucher is a signed, cumulative claim by a capped signer and a node redeems only its own lane. The residual is the signing key itself — a compromised key can authorize up to its `spending_cap`, retired by the capability's `expiry` (see [Redemption while the pool is Open](#redemption-while-the-pool-is-open-no-dispute-window)).

- **Status precondition:** status `Open` or `Closing` with `block.timestamp < disputeDeadline` (a node may redeem during the grace window). Any other group is rejected as `PoolClosed`.
- **Payee:** `msg.sender`. A voucher entry carries no payee field; the contract substitutes `msg.sender` when it rebuilds the signed hash, so one node cannot present another's voucher.
- **Pool:** named once per group, not per entry. The status gate runs once for the group, before its registrations, so a closed pool skips its whole group rather than registering signers against a pool that can no longer pay. The other groups of the call still redeem.
- **Register each signer at its larger terms.** For each `capabilities` entry whose `spending_cap` or `expiry` exceeds the registered value, and whose `spending_cap` is not zero and `expiry` not past, verify the signature (an EIP-712 `Capability` over `{signer, spending_cap, poolId, expiry}` recovered by ECDSA to `pool.owner` or an issuer within its `issuerValidUntil`; see [EIP-712 Voucher Signature](#eip-712-voucher-signature)), then set `cap = max(cap, spending_cap)` and `expiry = max(expiry, expiry')`. `spent` is unchanged. A signature from neither the owner nor a key the owner ever made an issuer records nothing and is rejected as `InvalidCapabilitySignature`. A revoked issuer past its deadline records nothing and is not reported. Any other entry is a no-op.
- **Voucher validation.** Verify `voucherSig` against `signer` over `{poolId, signer, msg.sender, cumulative, bytesDelivered, chainRoot, chunkPrice}` (see [EIP-712 Voucher Signature](#eip-712-voucher-signature)), and reject the voucher as `InvalidVoucherSignature` when it does not recover; require `block.timestamp < authorized[poolId][signer].expiry`.
- **Claim resolution.** Split `chainMeter` into `chunkPrice = uint64(chainMeter >> 8)` and `chainIndex = uint8(chainMeter & 0xff)`, and reject the voucher as `ChainMeterReservedNonZero` unless the reserved upper 23 bytes are zero. Then hash `preimage` forward `chainIndex` times and require the result to equal `chainRoot` (reject as `BadPreimage`). The index needs no separate bound check: extracting it as a `uint8` caps it at `MAX_CHAIN_LENGTH` (255) by construction, the same bound the one-byte wire index carries. The reserved-span check is the only structural check the packed word adds. Then `claimed = cumulative + chainIndex × chunkPrice` over `claimedBytes = bytesDelivered + chainIndex × CHUNK_BYTES`, and the pool pays the claim without clamping bytes ([Rate-floor enforcement](#rate-floor-enforcement)). A sealed voucher (`chainRoot = 0`, `chainIndex = 0`, zero preimage) resolves to exactly `cumulative` through the same check. Redemption is cumulative; the voucher carries no nonce.
- **Effects (checks-effects-interactions):** per group, read `remaining = deposit − totalRedeemed` once. Per voucher, let `w = watermark[poolId][signer][msg.sender]`; compute `desired = claimed − w.amount`, `capRoom = cap − spent`, and `paid = min(desired, capRoom, remaining − groupPaid)` where `groupPaid` is what earlier vouchers in this group already drew; if `paid == 0` the entry is skipped with no state written. Otherwise compute `bytesDelta = claimedBytes − w.bytesDelivered` and `bytesPaid = mulDiv(bytesDelta, paid, desired)`; set `w.amount += paid`, `w.bytesDelivered += bytesPaid`, `spent += paid`, and accumulate `paid` into `groupPaid` and `bytesPaid` into the call totals. At the group's end `totalRedeemed += groupPaid` in one write. After every group, `safeTransfer(msg.sender, totalPaid * operatorBps / 10000)` once, in the same transaction, and add the remainder and `totalBytes` to `pending[msg.sender]`; a batch that paid nothing writes nothing. `pending` is purely additive (`+=`); `bytesPaid` counts only paid bytes (`== bytesDelta` when the pool is solvent), so served bytes never outrun paid USDC and each paid byte and USDC unit is counted exactly once. Advancing `w` by `paid` (not to `claimed`) is what makes a partially-paid draw retriable — re-presenting the same voucher and preimage after a top-up collects the rest.
- **Modifiers:** `nonReentrant`.
- **Emits:** one `PoolRedeemed(poolId, provider, lanes[])` per group that paid, where each `lanes` entry is `{signer, newPaidCumulative, bytesPaid}`. A group that paid nothing emits nothing. One `ClaimsRejected(provider, items[])` per call that rejected an entry, where each item is `{poolId, signer, reason}`.

Redemption changes nothing about off-chain voucher exchange. Signers keep sending cumulative vouchers up to their cap, and the node keeps accepting them; the node reads the authoritative on-chain lane watermark (`w.amount`, the cumulative paid) and redeems the strongest claim it holds against it — the latest signed voucher, extended by a preimage only when no later signature supersedes it. Deciding *when* to redeem is node operational policy, bounded only by the capability `expiry` and the grace window.

**Tracking owed vs. paid.** A node tracks the *paid* side from **its own redemptions**. Only the provider redeems its lanes, so only the node's own `redeemMany` transactions move its paid watermarks. The receipt of each `redeemMany` that the node lands holds one `PoolRedeemed` for each pool group that paid. The node walks the `lanes` array of each event and sets the paid cumulative of each named lane to the `newPaidCumulative` of that entry. The cumulative, not the amount paid, makes the update idempotent: a receipt that the node reads twice writes the same value. A drained-pool partial pay is recorded exactly, and the node never assumes that its voucher cleared. Before the node submits a batch, it reads `getWatermarks` for the planned lanes. This read catches a redemption whose receipt the node did not get, for example a receipt wait that timed out or a landing across a restart. The same receipts are the only source of the node's earnings ledger. The USDC `Transfer` from the pool to the operator in a receipt is the net income of that redemption, and the `bytesPaid` of its `PoolRedeemed` lanes are the bytes it paid for. The node reads no event log for the paid side or for the ledger. A landed receipt can also hold one `ClaimsRejected`. The node counts and logs each rejected item. It keeps a rejected claim of a lane out of later redemptions until a later voucher raises the claim, because the pool rejects the same claim again. A rejection is not a failure of the transaction: the pool paid the rest of the batch. Only a revert fails the whole batch, and a revert is batch-wide, so the node does not split the batch to find a bad claim. It leaves the claims for the next sweep. *Owed* is the strongest claim the node holds per lane — the highest accepted voucher cumulative, extended by any deeper preimage it has verified (`amount + verified_index × chunk_price`), persisted for replay-safety ([Off-chain voucher state persistence](#off-chain-voucher-state-persistence)). Counting only the signed cumulative would understate a lane by up to one whole chain. `unredeemed = owed − paid`, summed across a pool's lanes, is the in-flight value the reserved floor `M` must cover, and what keeps a lane pending until it is fully collected. Three read-calls serve as an optional pre-flight. `getPool` gives `deposit − totalRedeemed`. `getAuthorization` gives `cap − spent`. `getWatermarks` gives the paid cumulative of each lane in one batch. The node uses them to skip a redemption that would pay nothing, against a dry pool or against a lane the chain already shows settled, and `getWatermarks` also updates the paid watermarks as above. The batch size is node policy, not a protocol constant, so a large plan set takes more than one call. All of this survives a restart: paid is in the persisted per-lane store with owed, and the next pre-submit `getWatermarks` read corrects it.

#### Chain walk and redemption cost

Redemption resolves a claim before it pays it, so the question is what that resolution costs relative to the pre-PayWord voucher. Two costs are separable: the walk, and the calldata.

**The walk is bounded and rare.** The contract always hashes forward from the submitted preimage to `chainRoot`. It never hashes from a stored intermediate, so it keeps no chain state and needs no root-matching branch. The cost is `chainIndex` keccaks, capped at `MAX_CHAIN_LENGTH` — about 16k gas at full depth, and zero at `chainIndex = 0`. A node reaches full depth only when a payer abandons a stream mid-chain: every rollover and every close emits a fresh signed voucher that folds the exhausted chain into `amount`, and those redeem at index 0. A finalized delivery therefore never walks.

**The calldata is flat and mostly zero.** `chainRoot` and `preimage` ride on every redemption whether it walks or not, and the packed `chainMeter` rides with them — three words, not four, because `chunkPrice` and `chainIndex` share one ([Voucher signatures are compact, and their signers are EOAs](#voucher-signatures-are-compact-and-their-signers-are-eoas)). On a payment chain that prices compressed calldata, calldata dominates cost here, and a **closing** voucher carries a zero root, a zero preimage, a zero index, and a small `chunkPrice` — nearly all zero bytes, which compress to almost nothing. A non-zero `chainRoot` costs 32 real bytes and appears only when a node redeems a mid-transfer rollover voucher, which it usually need not: it can redeem once at or after the close.

**Net.** A cooperative, finalized redemption costs approximately the pre-PayWord baseline. The walk and the non-zero-root calldata are confined to the mid-chain abandonment path, which is the path where the alternative is collecting nothing. Keeping `chain_length` and `chunk_bytes` out of the signed voucher ([EIP-712 Voucher Signature](#eip-712-voucher-signature)) offsets part of the flat calldata addition.

#### Initial deployment values

The constructor takes `(usdc, tokenMessenger, sweepRecipient, sweepDomain, disputeWindow, operatorBps, minDeposit, pauser)` per [ADR 016 § Contract Inventory](016-contract-interactions.md#contract-inventory). Every one is an immutable. The constructor MUST reject a zero address among `(usdc, tokenMessenger, sweepRecipient, pauser)` and an `operatorBps` above 10000. `sweepRecipient` is the governance-chain `CctpSweepReceiver` and `sweepDomain` is its CCTP domain (Ethereum is domain 0). The receiver hands each sweep to `FeeRouter` ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)). A pool does not expire, so it configures no duration parameter.

Reference deployment values: `disputeWindow` is **172800 seconds (48 hours)**, `operatorBps` is **9000** (90%), and `minDeposit` is **0**, so the Sybil floor is dormant (see [Minimum deposit](#minimum-deposit)). The operator guarantee is the immutable `operatorBps`, and governance cannot lower it. The rest of each redemption is the protocol share, which the governance-chain `FeeRouter` pays to the fee recipient (see [FeeRouter Integration](#feerouter-integration)).

#### L2 sequencer censorship

An owner (or a colluding sequencer or validator group) calls `closePool` and ensures a node's redemption transactions are censored for the full grace window, so the owner can `reclaim` the remainder before the node is paid. On a rollup, counterparties fall back to forced inclusion through the parent chain, which takes up to the chain's forced-inclusion delay. If the grace window is no longer than that delay, the node's forced-included redemption lands too late.

**Censorship window.** The censorship window of a payment chain is the longest time that any party can keep a transaction off the chain. On a rollup, it is the forced-inclusion delay through the parent chain. On a layer 1, it rests on the validator set. The chain meets the rule only if no party, and no small group of validators, can hold a transaction back for the grace window. A chain with a permissioned validator set puts that trust into every pool on it.

**Mitigation — grace window above the censorship window.** `disputeWindow` is a per-deployment immutable and MUST exceed that payment chain's censorship window. This is an admission rule for a payment chain (see [Appendix: Governance Chain and Payment Chain Admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission)), not a governance bound. The reference value of 48 hours leaves at least 24 hours of effective redemption time on a chain with a censorship window of 24 hours or less. There is no on-chain forced-inclusion detection or deadline extension. A signed force-included redemption is indistinguishable on-chain from a sequencer-included one, so the window itself carries the guarantee. A node also keeps a margin below the capability `expiry` (see [Revocation](#revocation)), so it does not depend on the grace window alone.

#### Events

All events use indexed `poolId` plus an indexed actor field where applicable.

| Event | Emitted by | Non-indexed fields |
| --- | --- | --- |
| `PoolOpened(poolId, owner, …)` | `openPool` | `deposit` |
| `PoolToppedUp(poolId, …)` | `topUp` | `additionalDeposit, newDeposit` |
| `PoolRedeemed(poolId, provider, …)` | `redeemMany` | `lanes[]`, one `{signer, newPaidCumulative, bytesPaid}` entry per lane the group paid: `newPaidCumulative` is that lane's cumulative paid amount after the redemption, `bytesPaid` its paid-proportional byte count |
| `ClaimsRejected(provider, …)` | `redeemMany` | `items[]`, one `{poolId, signer, reason}` entry per rejected entry of the call, in input order; `signer` is zero for `PoolClosed` ([Redemption and Close](#redemption-and-close)) |
| `PoolCloseInitiated(poolId, owner, …)` | `closePool` | `disputeDeadline` |
| `PoolReclaimed(poolId, owner, …)` | `reclaim` | `ownerRefund` (= `deposit − totalRedeemed`) |
| `Swept(operator, …)` | `sweep` | `bytes, usdc`; one event per operator in the batch |
| `SweepSent` | `sweep` | `usdc` (the batch total), `maxFee` |

`PoolOpened` indexes `poolId` and `owner`, so an owner lists its pools via `eth_getLogs(topics=[PoolOpened, *, paddedOwnerAddress])`; an indexer keys on `poolId`. `PoolRedeemed` indexes `poolId` and `provider`, so an indexer or an operator audit (`decdn node earnings --address`) filters on one `provider` address to list every lane it is paid on; `signer` rides in the `lanes` array instead of a topic, which is what lets one event carry a whole group. `Swept` indexes `operator`, so an operator finds every sweep that carried its share, whoever sent the batch. The node reads no event log: it decodes `PoolRedeemed` from the receipts of its own `redeemMany` transactions ([ADR 019 § Chain state reads](019-node-onboarding.md#chain-state-reads)).

An owner reconciling its pools after a restart reads its own `ownerPoolNonce` and recomputes each `poolId` (ids are derived per nonce, so there is no separate counter to drift), then re-hydrates each via `getPool`. A node does not enumerate pools from chain state — a pool names no provider — so it reconstructs its lanes from its own persisted `PoolStateStore` ([Off-chain voucher state persistence](#off-chain-voucher-state-persistence)) and confirms each on-chain via `watermark[poolId][signer][provider]`. It reads `getWatermark` for a single lane. It reads `getWatermarks` for a batch of lanes in one call. A signer learns the `poolId` and its cap from the capability the owner issued it.

The split of each sweep emits its own events from the governance-chain `FeeRouter` (see [FeeRouter Integration](#feerouter-integration)).

**No pool expiry.** A pool has no lifetime cap and never expires; it is opened once and reused indefinitely. The money layer carries **no max-duration parameter** and no time-based reclaim — fund recovery is owner-initiated regular close (`closePool` then `reclaim` after the grace window), on demand, never time-triggered. Only **capabilities** carry an `expiry`, a short TTL that serves revocation (see [Revocation](#revocation)); the pool itself does not. Owner funds are therefore never stranded, and a node's serving window is bounded by each signer's capability `expiry` — the deadline redemption enforces per lane.

**Close and reclaim lifecycle:**

- `closePool(poolId)` → requires status `Open`. **Owner only** (`require(msg.sender == pool.owner)`). Sets status to `Closing`, sets `disputeDeadline = block.timestamp + disputeWindow`, emits `PoolCloseInitiated`. No fund transfers. It only starts the grace window; it moves no node's earnings, so it needs no voucher and cannot understate a lane.
- `redeemMany` → still callable while `Closing` and before `disputeDeadline`, so a node cashes outstanding vouchers after the owner closes. See [Redemption behavior](#paymentpool).
- `reclaim(poolId)` → requires status `Closing` and `block.timestamp >= disputeDeadline`. Callable by any address; transfers `deposit − totalRedeemed` to `pool.owner`, sets status `Closed`, emits `PoolReclaimed`. Payouts already happened at each redemption.

**Immutable parameters.** `disputeWindow`, `operatorBps` and `minDeposit` are constructor arguments of the deployment. No bound table applies. The admission rule for `disputeWindow` is in [L2 sequencer censorship](#l2-sequencer-censorship). The pool holds no fee-percentage parameter beyond `operatorBps`. The governance-chain `FeeRouter` pays the swept service fee to the fee recipient ([ADR 026 § Fee split](026-tokenomics.md#fee-split)).

**Rate bound.** A node advertises whatever rate it configures. The buyer sees the signed rate in `StreamResponse` before it pays, so it protects itself by rejecting a rate it finds too expensive. The wire constant `MAX_RATE_PER_MB` = 1000 base units per MB (~$1/GB; [ADR 005](005-protocol.md#adr-005-wire-protocol)) is the absolute upper bound that honest requesters reject above. The expected market rate is $0.00001/MB (10 USDC base units per MB, or $0.01/GB). Node pricing is a market outcome: nodes compete on the rate they advertise, and a node that overprices loses selection ([ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh)).

### Rate-floor enforcement

The pool enforces no price floor and clamps no bytes. It settles each voucher's **cumulative** `amount` in full. It accrues the paid-proportional byte count in `pending`.

The delivery floor is a governance-chain `FeeRouter` parameter. It prices vote weight: the `FeeRouter` credits `min(bytes, amount * 1 MiB / deliveryFloor)` for each swept share, where `amount` is the USDC that the share pays to the fee recipient (see [ADR 026 § Fee split](026-tokenomics.md#fee-split)). This binds credited bytes to real USDC and restores the proportional-cost assumption that [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) relies on. A voucher cannot decouple a large `bytesDelivered` from a tiny `amount`, because the excess bytes earn no credit.

Each redemption's byte count is bounded by that redemption's own payment: `bytesPaid = mulDiv(bytesDelta, paid, desired)`. A partial-drain payment accrues only the bytes its money buys.

The node never mirrors the floor on the wire. It advertises its configured `rate_per_mb` verbatim and checks that each voucher pays that rate for the bytes the voucher covers, which protects its own per-delta revenue. A node that quotes below the floor keeps serving and keeps its money. It loses only vote-weight credit on the sub-floor bytes.

### FeeRouter Integration

The pool and the governance-chain `FeeRouter` meet through a sweep. The pool pays the operator its share on the payment chain. The `FeeRouter` receives the protocol share on the governance chain and pays all of it to the fee recipient in the same call. It holds no USDC. The split and the vote-credit checks live in [ADR 026 § Fee split](026-tokenomics.md#fee-split).

#### Redemption-path interface

A redemption pays `msg.sender` `operatorBps` of the paid amount in the same transaction (the reference deployment uses 90%). The remainder and the paid-proportional byte count (`bytesPaid = mulDiv(bytesDelta, paid, delta)`) accrue in `pending[operator]`. `redeemMany` accrues the batch totals in one write, since every voucher in a batch is redeemed for the same payee.

`sweep(operators[])` is permissionless. It sends the pending shares of 1 to `MAX_SWEEP_BATCH` (32) operators in one bridge transfer. The sweep skips a listed operator with no pending share. A repeated operator reads zero after its first entry, so the sweep skips it too. So a sweep of one listed operator by someone else never reverts the batch. The batch total must be non-zero. The pool sets no floor on it. Each sweep costs one receive on the governance chain. Whoever calls `receiveSweep` pays for that receive ([Appendix: L2 deployment § Sweep cost](appendix-l2-deployment.md#sweep-cost)). Many small operators share one receive in one batch. The sweep resets each `pending[operator]` before the external call. It calls CCTP V2 `depositForBurnWithHook` once for the total, with standard finality, with `mintRecipient` and `destinationCaller` set to `sweepRecipient`, and with `hookData = abi.encode(SweepShare[])`, one `(operator, servedBytes, amount)` entry per swept operator in input order. It sets `maxFee` to the messenger's `getMinFeeAmount(total)` at call time. When the messenger does not expose `getMinFeeAmount`, `maxFee` is 0. Circle charges no fee on standard transfers. The deployed `TokenMessengerV2` has no minimum fee and no `getMinFeeAmount`. Circle can add both through its proxy. The pool reads the fee at each sweep, so a pool with immutable parameters stays able to sweep after that change. The operator has its own reason to sweep: the sweep carries its vote weight, if governance lists the `PaymentPool` deployment as a known pool ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)). The operator sends the sweep with `decdn node sweep`. By default the command sweeps only the operator. `--with` adds other operators to the same batch, so they share one receive. The node daemon does not sweep. An operator sweeps once per epoch, so its pending bytes stay within the capacity clamp of [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). The `CctpSweepReceiver` receives the message and calls `FeeRouter.depositSweep(sourceDomain, pool, operator, bytes, share)` once per entry. While the operator participates and the deployment is a known pool, `FeeRouter` credits the bytes to `bytesPerEpoch[operator][epoch]` for the epoch of the arrival block. It pays the minted USDC to the fee recipient. `DecdnGovernor._getVotes` reads that accumulator per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight). The full `IFeeRouter` interface is canonical in [ADR 016](016-contract-interactions.md#adr-016-smart-contract-interaction-model).

#### Redemption-path invariants

1. **Atomic operator payout.** The `operatorBps` share MUST land in the operator's wallet in the same transaction as each redemption. There is no claim step, no keeper, and no off-chain queue. This is the Case A cashflow guarantee from [ADR 026 § Operator economics](026-tokenomics.md#operator-economics). Governance cannot lower it.
2. **No reentry.** `redeemMany` and `sweep` hold a `nonReentrant` guard.
3. **Accrued deltas partition each lane's cumulative.** Each redemption accrues a distinct, non-overlapping delta of the same lane, so each byte and USDC unit is counted exactly once.
4. **A sweep never pauses.** `redeemMany` and `sweep` stay live when the pool is paused.

Conservation and split invariants live with the `FeeRouter` in [ADR 026 § Fee split](026-tokenomics.md#fee-split) and [ADR 016](016-contract-interactions.md#adr-016-smart-contract-interaction-model).

#### Node-to-node redemptions

**Node-to-node cache-miss paid pulls use the same redemption path as client-to-node redemptions.** When node B pulls a blob from origin-backed node A and pays from its own pool, node A's redemption has no node-aware branch. The operator share is paid at once and the protocol share accrues. Uniform treatment keeps the contract surface minimal and makes the wash-trading deterrent hold: a self-paid pool pays the protocol share on every cycle (see [ADR 036 § Wash-trading as vote-buying](036-served-bytes-voting-weight.md#wash-trading-as-vote-buying)).

- Node-to-node bytes accumulate in the same per-epoch byte counters and count toward vote weight, bounded by the per-operator vote cap and the [ADR 036 § Wash-trading as vote-buying](036-served-bytes-voting-weight.md#wash-trading-as-vote-buying) cost model.
- A pool is node-to-node when both the `owner` and the redeeming `provider` addresses have a registered NodeId binding (see [NodeId-to-Ethereum Binding](#nodeid-to-ethereum-binding)). That test is a governance-chain read. Nodes use it only as policy for **admission priority** ([§ Admission and Priority](#admission-and-priority)). The payment chain never reads it.
- Redemption and sweep events are public, so node-to-node wash-trading patterns are observable on-chain by anyone.

#### Redemption sequence

End-to-end payment-token flow is diagrammed in [ADR 016 § USDC Flow (Payments)](016-contract-interactions.md#usdc-flow-payments).

### EIP-712 Voucher Signature

Capability and voucher signatures use [EIP-712](https://eips.ethereum.org/EIPS/eip-712) typed structured data to prevent cross-chain, cross-contract, and cross-environment replay.

**Domain separator:**

```solidity
bytes32 constant DOMAIN_TYPEHASH = keccak256(
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"
);

bytes32 public immutable DOMAIN_SEPARATOR;

constructor() {
    DOMAIN_SEPARATOR = keccak256(abi.encode(
        DOMAIN_TYPEHASH,
        keccak256(bytes("PaymentPool")),   // name
        keccak256(bytes("1")),                      // version
        block.chainid,                              // chainId
        address(this)                               // verifyingContract
    ));
}
```

The domain separator binds every capability and voucher to a specific contract deployment on a specific chain. A signature made for one chain cannot be replayed on another, and one made for one `PaymentPool` deployment cannot be replayed against a redeployed contract at a different address. The voucher and capability domain binds the payment chain id and the pool address. The `OperatorRegistry` domain binds the governance chain. A node signs vouchers under the payment-chain domain and `operator_sig` under the `OperatorRegistry` domain ([ADR 005 § Signer binding](005-protocol.md#signer-binding)).

**Capability type** (signed by the owner or an issuer, verified once per signer on first redemption):

```solidity
bytes32 constant CAPABILITY_TYPEHASH = keccak256(
    "Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)"
);
```

The capability names no provider — it is node-agnostic, valid at every node. Redemption recovers its signer, checks it against `pool.owner` and the pool's issuers, and stores `{cap: spendingCap, expiry, spent: 0}` in `authorized[poolId][signer]`.

**Voucher type** (signer-signed, node-addressed):

```solidity
bytes32 constant VOUCHER_TYPEHASH = keccak256(
    "Voucher(bytes32 poolId,address signer,address provider,uint256 amount,"
    "uint256 bytesDelivered,bytes32 chainRoot,uint256 chunkPrice)"
);
```

`signer` and `provider` are both in the signed payload: `signer` binds the voucher to the authorized key redemption validates against, and `provider` binds it to a single payee, so one node cannot redeem another node's voucher — it is signed but not sent, and the contract substitutes `msg.sender` when it rebuilds the hash. `amount` and `bytesDelivered` are the lane's cumulatives, and the settlement anchor a chain extends. `chainRoot` heads that chain, or is `0` for a sealed voucher; `chunkPrice` is signed so the claim arithmetic is fixed at signing time. `chain_length` and `chunk_bytes` are **not** signed: both are protocol constants ([Chunk Cadence](#chunk-cadence), [Chain length and rollover](#chain-length-and-rollover)), so signing them would pay calldata for values every party already holds. The typehash declares `chunkPrice` as `uint256` and keeps it there: redemption carries it inside the packed `chainMeter` word, decodes it, and widens it back to `uint256` before rebuilding the struct hash, so the packing is invisible to every signer and changes no digest. Adding two signed fields is a Tier-3 change under [ADR 013 § Signed Field Freezing](013-schema-evolution.md#signed-field-freezing); before mainnet it lands as one straight wire cut with no compatibility shim. The voucher carries no epoch: per-operator-epoch attribution is derived by the `FeeRouter` at sweep arrival as `epoch = uint64(block.timestamp / EPOCH_LENGTH)`, so a sweep's bytes credit the epoch of its arrival block. A node redeems whenever it chooses within the capability `expiry` (the per-signer redemption deadline) and the grace window, so the practical bound on epoch-shifting is that `expiry` — a second-order effect on emission share that shrinks as the active-operator set grows.

**Signature digests:**

```solidity
bytes32 voucherDigest = keccak256(abi.encodePacked(
    "\x19\x01",
    DOMAIN_SEPARATOR,
    keccak256(abi.encode(VOUCHER_TYPEHASH, poolId, signer, provider, amount, bytesDelivered, chainRoot, chunkPrice))
));

bytes32 capabilityDigest = keccak256(abi.encodePacked(
    "\x19\x01",
    DOMAIN_SEPARATOR,
    keccak256(abi.encode(CAPABILITY_TYPEHASH, signer, spendingCap, poolId, expiry))
));
```

**Verification:** The **capability** is verified by ECDSA only: `ECDSA.tryRecover(digest, r, vs)` over the EIP-2098 compact pair, which rejects a high-`s` signature. The recovered key must be `pool.owner` or an issuer with `block.timestamp <= issuerValidUntil[poolId][key]`. There is no ERC-1271 path. A capability stays valid after nodes serve against it, whatever code the owner later attaches to its address. A node verifies a capability by recovery plus one cached `getIssuers` read, with no `eth_call` into owner code. A smart-account owner delegates signing with `setIssuer` ([Capability delegation](#capability-delegation)).

The check rejects a capability from a key that is neither the owner nor a key the owner ever named (`issuerValidUntil == 0`) as `InvalidCapabilitySignature`. A revoked issuer past its deadline is different: its capability registers nothing and is not reported, like a capability whose `expiry` has passed. So a node that misses an issuer's deadline loses only that lane. A node accepts an issuer's capability only while the issuer is valid, and it has until the issuer's deadline to land the registration, as it has until `expiry` for any capability.

The registration is a static struct of five words, 160 calldata bytes. Every first-time signer pays for one inside `redeemMany`, so its width is part of the node's redemption floors.

#### Voucher signatures are compact, and their signers are EOAs

The **voucher** is verified with `ECDSA.tryRecover(digest, r, vs)` against `signer` — a plain `ecrecover` over the [EIP-2098](https://eips.ethereum.org/EIPS/eip-2098) compact pair, where `vs` is `s` with the recovery bit in its top bit. A conforming signer always produces a low-`s` signature, which is what leaves that bit free, and a high-`s` signature is rejected — the same malleability bound the hardened `ECDSA.recover` enforces.

Two 32-byte words instead of a `bytes` blob is what makes `LaneVoucher` a **static** ABI struct: an array of it carries no per-element offset, no length word and no padding. Count the width in **words**, because that is what the struct's static layout makes exact — every field occupies one 32-byte word whatever its declared type, so a `uint8` costs exactly as much calldata as a `bytes32`.

`LaneVoucher` is 5 words today. PayWord adds three, for **8 words / 256 bytes**:

| # | Field | Type | Contents |
| --- | --- | --- | --- |
| 1 | `signer` | `address` | the capability-authorized spending key |
| 2 | `cumulative` | `uint64` | the lane's signed cumulative USDC |
| 3 | `bytesDelivered` | `uint64` | the lane's signed cumulative bytes |
| 4 | `r` | `bytes32` | EIP-2098 compact signature, first word |
| 5 | `vs` | `bytes32` | EIP-2098 compact signature, second word |
| 6 | `chainRoot` | `bytes32` | head of the chain this voucher opens; `0` seals the voucher |
| 7 | `preimage` | `bytes32` | the released value being redeemed; `0` at index 0 |
| 8 | `chainMeter` | `uint256` | **packed**: `chunkPrice` and `chainIndex` in one word |

Word 8 is the packing that keeps the struct at 8. `chunkPrice` needs 64 bits and `chainIndex` needs 8, so both fit one word with room to spare, and neither has to spend a word of its own:

```
chainMeter (32 bytes, big-endian)

 byte  0                     22 23            30 31
      +------------------------+----------------+--+
      |  reserved — MUST be 0  |   chunkPrice   |ci|
      +------------------------+----------------+--+
         23 bytes                 8 bytes (u64)  1 byte (u8)

chunkPrice = uint64(chainMeter >> 8)
chainIndex = uint8(chainMeter & 0xff)
```

The reserved 23 bytes MUST be zero, and redemption MUST reject the voucher as `ChainMeterReservedNonZero` on a non-zero value there rather than mask it away. That keeps the word extendable — a later field can claim reserved bits without any voucher signed today being reinterpretable — and it costs one comparison. Because the reserved span is zero and `chunkPrice` is small, the packed word is nearly all zero bytes on the wire, so it compresses about as well as the two separate words it replaces.

**Packing changes no signature.** `chainIndex` is a redemption parameter, not a signed field: the signed voucher is still `{poolId, signer, provider, amount, bytesDelivered, chainRoot, chunkPrice}`. The contract decodes `chunkPrice` out of `chainMeter` and rebuilds the EIP-712 struct hash with it widened to `uint256`, exactly as the typehash declares ([EIP-712 Voucher Signature](#eip-712-voucher-signature)). A signer never sees the packed representation, so no client signing code changes and the digest is identical to the unpacked layout.

The struct stays static: `uint256` is a fixed-width type, so an array of `LaneVoucher` still carries no offsets, no length words and no padding. The added width is also mostly zero on the common path — a closing voucher carries a zero root, a zero preimage, and a `chainMeter` whose only non-zero span would be `chunkPrice`, which is itself zero on a sealed voucher. That is what keeps a cooperative redemption at roughly the pre-PayWord cost on a compressing L2 — see [Chain walk and redemption cost](#chain-walk-and-redemption-cost). Recovery also skips the `EXTCODESIZE` an ERC-1271 check would do on a cold signer address.

The cost is that a voucher signer must be an EOA. This is deliberate, and it is the same trade the rest of this section is built around: a lane is free to open while a pool is not, so an adversary funds one pool and spreads dust across many lanes, and the per-lane cost of a batch is what sets the floor on the balance a node can still afford to collect. A genuine publisher with millions of client lanes has exactly the same shape, so no per-lane minimum can separate the two — only a cheaper lane helps both. A pool *owner* is unaffected: the capability path keeps `SignatureChecker`, so a Safe can own a pool and delegate to EOA voucher signers. See [ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support) for the full account abstraction design — session keys operate on *who may sign* a voucher (the `signer` key), while the multiple concurrent independent signers on one pool are an accounting property (the sharded register), not a signature-validation one.

The `DOMAIN_SEPARATOR` is computed once in the constructor and stored as an immutable. If the contract is deployed behind a proxy and may be migrated to a different chain, it should be cached in a state variable and recomputed only when `block.chainid` changes (the pattern used by OpenZeppelin's `EIP712` base contract), rather than on every call.

### Voucher ordering

Vouchers carry **no nonce**. A voucher is ordered and replay-checked entirely by its cumulative `amount`. The node tracks the cumulative it has accepted per lane and expects the next voucher to advance it by the rate times the newly delivered bytes — `expected = last_amount + chunk_price × ⌈new_bytes / CHUNK_BYTES⌉` — so it needs no separate sequence field. Preimages order on the other axis: a reveal is placed by its chain index, and the deepest verified index wins ([Concurrent Streams](#concurrent-streams)). The two axes meet at redemption, where `claimed = amount + chain_index × chunk_price` folds them into one monotone number. A voucher at or below the accepted cumulative is **already satisfied**: a sibling stream on the same lane has settled that cumulative already, so the node advances nothing. Such a voucher must still find the chunk it answers in lane headroom. If it does not, the node rejects it `AmountRegression` with the watermark bundle ([Concurrent Streams](#concurrent-streams)). A metering voucher also pays no whole chunk ([Concurrent Streams](#concurrent-streams)). This is what makes a root-voucher resend free, and why re-anchoring a stream costs no round trip ([Concurrent Streams](#concurrent-streams)). A **divergent** voucher — the same `amount` with different `bytes_delivered`, the same money for more bytes or for fewer — is rejected `BytesRegression`. On-chain redemption is likewise cumulative (it pays `claimed − paid`, which reduces to `cumulative − paid` at index 0), so an already-redeemed or stale claim pays `0`, and the same voucher can be re-presented after a top-up to collect a drained-pool shortfall — only the unpaid remainder is left.

### Node Registry

The on-chain node registry is part of the `OperatorRegistry` contract, which also holds each operator's TOKEN deposit and charges the per-epoch burn ([ADR 042](042-participation-and-capacity-burn.md#the-deposit)). The registry and the bindings below are governance-chain state. The payment chain never reads them. Participation needs both a registered node and a deposit that pays the epoch's burn, so one contract holds both and needs no cross-contract call to decide it ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). Registration itself needs no deposit: an origin registers and never funds one ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)).

> **No fee-discount path on the pool contract.** The payment contract has no fee toggle tied to TOKEN. The operator's share is the immutable `operatorBps` of each pool. `OperatorRegistry` carries registration, the deposit and the burn ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)).

#### Data Structure

```solidity
struct NodeInfo {
    bytes32 nodeId;              // iroh NodeId (ed25519 public key, 32 bytes)
    address ethAddress;          // Ethereum address for payment pools (20 bytes)
    bool    active;              // false after deregistration or reclaim displacement (1 byte)
    uint64  lastMultiaddrUpdate; // block.timestamp of last multiaddr change (8 bytes)
                                 // ↑ ethAddress + active + lastMultiaddrUpdate pack into one slot
    bytes   multiaddrs;          // packed QUIC multiaddrs (length-prefixed entries)
    string  regionHint;          // ISO 3166-1 alpha-2 code (self-reported, unverified)
}
```

Field order is chosen for storage packing: `ethAddress` (20 B), `active` (1 B) and `lastMultiaddrUpdate` (8 B) share one 32-byte slot, so `NodeInfo` takes four slots. `active` means registered. Participation is separate per-operator account state: the deposit, the run and the floor ([ADR 042 § The rate index and the lazy charge](042-participation-and-capacity-burn.md#the-rate-index-and-the-lazy-charge)). `multiaddrs` uses `bytes` rather than `string[]` for gas efficiency: a packed array of `(uint16 length, bytes data)` entries, parsed off-chain by clients. Maximum encoded size is bounded by the governable `maxMultiaddrSize` parameter (initial value 1024 bytes; safety bounds 64–1024 bytes per [ADR 009](009-governance.md#adr-009-governance-model)).

#### Interface (additions to OperatorRegistry)

```solidity
// --- Node Registry ---

// Registration needs no deposit. A deposit that covers one epoch at the
// current rate also joins the caller from the next epoch (ADR 042).
function registerNode(
    bytes32 nodeId,
    bytes calldata multiaddrs,
    string calldata regionHint,
    bytes32 termsHash,                // must equal currentTermsHash (ADR 019 § Terms Acceptance)
    bytes calldata ed25519Signature   // proves caller controls nodeId's ed25519 private key
) external;

function updateMultiaddrs(bytes calldata multiaddrs) external;

function deregisterNode() external;

// Region self-attestation (ADR 030 § Region update): length-checked, no cooldown
function updateRegion(string calldata newRegion) external;

// NodeId reclaim (production — legitimate owner reclaims a squatted NodeId)
function reclaimNodeId(
    bytes32 nodeId,
    bytes calldata ed25519Signature
) external;

// Views
function getNodeByAddress(address ethAddress) external view returns (NodeInfo memory);
function isActiveNode(bytes32 nodeId) external view returns (bool);
function getRegisteredNodeCount() external view returns (uint256);
function getRegisteredNodes(uint256 offset, uint256 limit)
    external view returns (
        NodeInfo[] memory page,
        bool[] memory active,      // isActive
        uint64[] memory since,     // participatingSince
        uint64[] memory boundEpoch // nodeIdBoundEpoch
    );
function isRegistered(address operator) external view returns (bool);

// State — per-nodeId nonce for ed25519 registration replay protection
mapping(bytes32 => uint64) public registrationNonce;

// Events
event NodeRegistered(
    bytes32 indexed nodeId,
    address indexed ethAddress,
    bytes multiaddrs,
    string regionHint,
    uint64 registrationNonce
);
event NodeMultiaddrUpdated(bytes32 indexed nodeId, bytes multiaddrs);
event NodeDeregistered(bytes32 indexed nodeId);
event RegionUpdated(bytes32 indexed nodeId, string oldRegion, string newRegion);
event NodeIdReclaimed(bytes32 indexed nodeId, address indexed previousOwner);
```

`registerNode` emits both `NodeRegistered` and `NodeIdBound` ([§ On-Chain Registration](#on-chain-registration)) — the latter ensures off-chain indexers tracking the authoritative `nodeIdToAddress` mapping see initial registrations alongside rebindings.

#### Constraints

- **One-to-one mapping.** Each `nodeId` maps to exactly one `ethAddress` and vice versa. Enforced with `require(nodeByAddress[msg.sender].nodeId == bytes32(0))` and `require(nodes[nodeId].ethAddress == address(0))`, where `bytes32(0)` is the sentinel for "unregistered". This enforces a one-deposit-per-node invariant.
- **`registerNode` rejects `nodeId == bytes32(0)`** (reserved as the unregistered sentinel). It binds `msg.sender` to `nodeId` — the caller's Ethereum address becomes `ethAddress`. This binding is on-chain and distinct from the ephemeral per-session `NodeId`-to-address binding in [§ Off-Chain (Ephemeral) Binding for Clients](#off-chain-ephemeral-binding-for-clients). `deregisterNode` does not clear `nodeIdToAddress`; only a rebind through `bindNodeId` or a `reclaimNodeId` clears it. The function performs one signature verification: the `ed25519Signature` parameter proves ownership of the NodeId's ed25519 private key — see [§ NodeId Ownership Verification](#nodeid-ownership-verification) below. `msg.sender` authenticates the Ethereum key, and the transaction carries `termsHash`, which records the operator's terms acceptance ([ADR 019 § Step 2.3 — Register node](019-node-onboarding.md#step-23--register-node)). `registerNode` then atomically writes the `nodeIdToAddress`/`addressToNodeId` mappings. There is no window in which a node is active in the mesh without a verifiable binding. The separate `OperatorRegistry.bindNodeId()` function in [§ On-Chain Registration](#on-chain-registration) remains available for rebinding (key rotation) after initial registration.
- **`deregisterNode` ends the run and keeps the deposit.** It sets `active = false`, removes the operator from the registered set, and increments `registrationNonce[nodeId]` to invalidate any previously issued ed25519 registration signatures for this NodeId. It settles the operator's charges and ends its run of participation (`Left`). The settled deposit stays withdrawable. A full exit is `deregisterNode` followed by `withdraw(type(uint256).max, to)` ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)). A pause never blocks either call.
- **Tenure follows participation.** `participatingSince(operator)` returns the first epoch of the operator's current run. It anchors the operator's `age_ramp` governance weight. A lapse, a deregistration or a `migrate` restarts it ([ADR 036 § Behaviors that follow from the formula](036-served-bytes-voting-weight.md#behaviors-that-follow-from-the-formula)).

#### Multiaddr Update Policy

A governable cooldown (0–86400 seconds, see [ADR 009](009-governance.md#adr-009-governance-model)) prevents a compromised node key from rapidly flipping multiaddrs to redirect traffic. The default is 0 (disabled) — `updateMultiaddrs` costs about 60k gas per call (see [Gas Costs](#gas-costs)), so a small mesh updating occasionally (IP change, port rotation) needs no rate limiting. Governance tightens the cooldown if abuse is seen.

#### Gas Costs

These are governance-chain (L1) gas units. Operators also need gas on each payment chain where they redeem and sweep.

| Operation | Estimated Gas |
| --- | --- |
| `registerNode()` | ~650k–1.15M gas |
| `updateMultiaddrs()` | ~60k gas |
| `deregisterNode()` | ~80k gas |
| `reclaimNodeId()` | ~600k–1.1M gas |

`registerNode` and `reclaimNodeId` include ~500k–1M gas for on-chain ed25519 signature verification (Solidity library) — a one-time cost per node lifetime. Estimates assume typical multiaddr sizes (2–4 addresses, ~200 bytes total); larger payloads increase storage gas proportionally.

#### Client Query Patterns

Three tiers, from simplest to most scalable:

1. **View functions.** `getRegisteredNodes(offset, limit)` with pagination. For tens of nodes, a single call with `limit = 100` returns the full node set. Clients call this on first startup to bootstrap their peer list, then track the registry active set for ongoing discovery (see [ADR 001 § Node Discovery](001-network.md#node-discovery-registry)).

2. **Event logs.** Clients index `NodeRegistered`, `NodeMultiaddrUpdated`, `NodeDeregistered`, and `RegionUpdated` events (indexed by `nodeId`) to maintain a local cache. More efficient than repeated view calls for larger node sets.

3. **Subgraph (future production).** A Graph Protocol subgraph indexing registry events for complex queries (nodes by region, active node count over time, churn analysis).

#### NodeId Ownership Verification

`registerNode` requires an ed25519 signature proving the caller controls the private key corresponding to `nodeId`. Without this proof, an attacker could front-run legitimate registrations by calling `registerNode` with someone else's NodeId — the attacker gains no traffic (cannot complete iroh QUIC handshakes with that identity), but under the one-to-one uniqueness constraint the legitimate owner is permanently blocked from registering. Even with the ed25519 verification overhead, the total `registerNode` cost (about 1M gas, with no deposit required) is low enough that squatting remains a cheap griefing/DoS vector without the ownership proof.

**Note:** The Ethereum key consents to the binding when it sends the transaction, because `registerNode` binds `msg.sender`. That consent does not prove ownership of the ed25519 NodeId. The ed25519 signature proves ownership and prevents NodeId squatting.

##### Signed message

The `ed25519Signature` parameter is an ed25519 signature over:

```
ed25519_sign(private_key, keccak256(abi.encodePacked(nodeId, msg.sender, block.chainid, registrationNonce[nodeId])))
```

Where `registrationNonce` is a per-`nodeId` counter. `deregisterNode`, `reclaimNodeId` and `migrate` increment it, and `bindNodeId` increments it for the NodeId it releases. The nonce prevents replay of old signatures after a node deregisters and a different address attempts to re-register the same `nodeId`. The `block.chainid` binding prevents cross-chain signature replay.

##### On-chain verification

EVM has no native ed25519 precompile, and no such precompile is deployed on the governance chain (see [Appendix: Governance Chain and Payment Chain Admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission)). Verification runs behind the `IEd25519Verifier` interface, implemented by a well-audited Solidity ed25519 library — the Smoo.th Crypto Lib EIP-6565 verifier — which performs the full RFC 8032 check (including in-EVM SHA-512, since no precompile is available) at strict-verification parity with `ed25519-dalek::verify_strict`, the check deCDN nodes run off-chain. A verifier more permissive than dalek would let an attacker bind a NodeId with a signature the network itself rejects, so parity is the security bar. This adds ~500k–1M gas to `registerNode`, a one-time cost per node lifetime — see [§ Gas Costs](#gas-costs).

##### Reclaim flow

If a NodeId was squatted (e.g., during a transition period or via a contract bug), the legitimate ed25519 key holder calls `reclaimNodeId(nodeId, ed25519Signature)`. This verifies the ed25519 signature over `keccak256(abi.encodePacked(nodeId, msg.sender, block.chainid, registrationNonce[nodeId]))`, deactivates the current holder's node if the reclaimed NodeId was its bound id (clearing the active flag, removing it from the registered set and ending its run of participation; its settled deposit stays withdrawable, as with `deregisterNode`), clears the NodeId↔address mappings (and zeroes the holder's now-stale `NodeInfo.nodeId` so the read views stay consistent with the cleared binding), increments `registrationNonce[nodeId]`, and emits `NodeIdReclaimed`. The caller can then call `registerNode` under their own address. An address that migrated away cannot reclaim. The call reverts `AddressMigrated` ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)). Reclaim does not require the caller to hold a deposit. It only proves ed25519 key ownership and clears the squatter's binding. `reclaimNodeId` is the sole reclaim mechanism: there is no admin override. Reclaim authority is gated entirely by ed25519 wire-key ownership (the iroh NodeId private key), distinct from the secp256k1 `StreamResponse` signature ([ADR 005 § Signer binding](005-protocol.md#signer-binding)) and from the Ethereum key that sends a binding transaction ([§ NodeId-to-Ethereum Binding](#nodeid-to-ethereum-binding)).

## Admission and Priority

Node admission and queueing policy — how a node decides which requests to serve under congestion — is implementation-defined and lives outside the protocol. The wire format carries no priority bits, the pool and voucher mechanisms encode no per-stream priority state, and different operators are expected to tune their policy differently. Congestion is expressed through the refusal class for "cannot serve now", `NotFound` ([ADR 005 § Open-time refusal classes](005-protocol.md#open-time-refusal-classes)). Every stream answers before admission, and the node sheds load at the first voucher, with a `StreamError` before any chunk ([ADR 005 § Admission](005-protocol.md#admission)). So an unpaid discovery open takes no shed slot, and a flood of opens cannot suppress truthful availability answers. A signed refusal is safe to sign freely: it states that the node delivers nothing. Two signals inform an admission policy:

- **Committed voucher rate.** The advertised `rate_per_mb` in `StreamResponse` is a **floor**, not equality — nodes verify `amount_delta / bytes_delta >= rate_per_mb`. Clients MAY commit at higher rates; nodes MAY use the committed rate as a per-stream priority key for **ordering admitted, in-flight streams** — it is a mid-stream signal (the first `Voucher` arrives only after `StreamResponse{ok: true}`), not an admission key — with the premium paid directly via [`FeeRouter.routeSettlement`](#feerouter-integration).
- **Participation.** `OperatorRegistry.isActive(address)` is readable on-chain, but only for requesters that are themselves registered operators, in practice node-to-node cache-miss pulls. Nodes MAY prioritize *admission* for participating operators, and MAY read `participatingSince` and `nodeIdBoundEpoch` for that policy ([ADR 042 § NodeId bind epoch](042-participation-and-capacity-burn.md#nodeid-bind-epoch)). Participation is not a usable signal for end-client requests (clients are not registered). There, lane eligibility must come from reputation, region, or an allow-list.

## NodeId-to-Ethereum Binding

The protocol requires a verifiable mapping between iroh NodeIds (ed25519 public keys) and Ethereum addresses (secp256k1-derived). This binding is used for pool and lane association and to attribute signed responses to a node ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). Two checks protect this mapping. The Ethereum key holder consents to the association by sending the binding transaction: the contract binds `msg.sender` and no other address. The `ed25519Signature` ([§ NodeId Ownership Verification](#nodeid-ownership-verification)) proves the NodeId's private key holder authorized the binding. This prevents NodeId squatting.

### Binding Message Format

The off-chain client binding ([§ Off-Chain (Ephemeral) Binding for Clients](#off-chain-ephemeral-binding-for-clients)) uses EIP-712 typed structured data, signed by the Ethereum private key:

```
BindNodeId(bytes32 nodeId)
```

Where `nodeId` is the 32-byte ed25519 public key (iroh `NodeId`). The binding carries no nonce: the node applies it only to the authenticated connection whose remote id is `nodeId` ([ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)).

The EIP-712 domain names the `OperatorRegistry` deployment (name `"OperatorRegistry"`, version `"1"`, chain ID, contract address). This prevents cross-chain replay. The domain is an off-chain namespace: no contract verifies this signature.

On-chain binding takes no EIP-712 signature. `msg.sender` authenticates the Ethereum key.

### On-Chain Registration

Node registration and NodeId binding are atomic. `OperatorRegistry.registerNode()` ([§ Node Registry](#node-registry)) accepts a `termsHash` parameter and an `ed25519Signature` parameter proving ownership of the NodeId's ed25519 private key (see [§ NodeId Ownership Verification](#nodeid-ownership-verification)). It requires `termsHash == currentTermsHash`, verifies the ed25519 signature, writes the `nodeIdToAddress`/`addressToNodeId` mappings, and emits `TermsAccepted(nodeId, termsHash, timestamp)` in the same transaction that adds the node to the mesh. This eliminates the window in which a node could be active without a binding that attributes its signed responses.

The standalone `OperatorRegistry.bindNodeId()` function below remains available for **rebinding only** (key rotation after initial registration). It is not needed at initial registration time.

**Canonical source of truth:** The `nodeIdToAddress` / `addressToNodeId` mappings — written atomically by `registerNode` at initial registration and by `bindNodeId` on rebinding — are the authoritative source for payment attribution and response attribution. `NodeInfo.ethAddress` in [§ Data Structure](#data-structure) is always `msg.sender`, so the two are consistent by construction under the one-to-one constraint. If the implementation stores both, `NodeInfo.ethAddress` MUST equal `nodeIdToAddress[nodeId]` at all times.

This creates an authoritative, publicly queryable mapping:

```solidity
// OperatorRegistry additions
mapping(bytes32 => address) public nodeIdToAddress;
mapping(address => bytes32) public addressToNodeId;
// The epoch the operator's current NodeId was bound (ADR 042 § NodeId bind epoch)
mapping(address => uint64) public nodeIdBoundEpoch;

// Bundled per-operator binding + participation view (off-chain origin discovery;
// ADR 016 § Off-Chain Read API, ADR 022 § Origin discovery). `nodeId` is
// `bytes32(0)` if the operator never registered or cleared their binding via
// rebinding; `active` is `isActive(operator)`.
function nodeIdOf(address operator) external view returns (bytes32 nodeId, bool active);

// True iff `operator` participates in the current epoch: it is registered and
// its deposit paid this epoch's burn (ADR 042 § Participation). Equal to
// `isParticipating(operator, currentEpoch)`.
function isActive(address operator) external view returns (bool);

// True while `operator` holds a registered node, with or without a deposit.
// Consumed by `OriginAssignment.addOrigin` and `pruneInactiveOrigin` per
// [ADR 011 § Origin Assignment
// Authority](011-content-takedown.md#origin-assignment-authority).
function isRegistered(address operator) external view returns (bool);

// Intended for rebinding (key rotation) only — initial binding is performed
// atomically inside registerNode(). Like registerNode, bindNodeId requires
// an ed25519 proof of the new NodeId's ownership. Without it, a rebinding
// would re-open the squatting vector that registerNode's ed25519 check closes
// (an attacker could bind an unbound NodeId they don't own, blocking the
// legitimate owner's registerNode). With the proof required on every binding
// path, no NodeId can be bound without proving ownership, so squatting is
// impossible and reclaimNodeId is a defense-in-depth backstop (for buggy
// bindings) rather than a routine remedy. Calling this before registerNode is
// permitted but only records a binding without registration or participation.
function bindNodeId(bytes32 nodeId, bytes calldata ed25519Signature) external {
    // Prove ownership of the new NodeId's ed25519 key (same message preimage
    // as registerNode; see § NodeId Ownership Verification).
    bytes32 ed25519Msg = keccak256(abi.encodePacked(nodeId, msg.sender, block.chainid, registrationNonce[nodeId]));
    require(ed25519Verify(nodeId, ed25519Msg, ed25519Signature), "invalid ed25519 signature");

    // Reject if nodeId is already bound to a different address
    address existingOwner = nodeIdToAddress[nodeId];
    require(existingOwner == address(0) || existingOwner == msg.sender, "NodeId bound to another address");

    // Clear caller's previous binding if rotating to a different NodeId, and
    // bump its registrationNonce so any pre-rotation ed25519 signature for the
    // released NodeId is invalidated (mirrors deregisterNode: every binding
    // exit requires a fresh ownership proof to re-bind).
    bytes32 oldNodeId = addressToNodeId[msg.sender];
    if (oldNodeId != bytes32(0) && oldNodeId != nodeId) {
        delete nodeIdToAddress[oldNodeId];
        registrationNonce[oldNodeId] += 1;
    }

    // A new NodeId records its bind epoch (ADR 042 § NodeId bind epoch).
    if (oldNodeId != nodeId) nodeIdBoundEpoch[msg.sender] = currentEpoch();

    nodeIdToAddress[nodeId] = msg.sender;
    addressToNodeId[msg.sender] = nodeId;

    // Keep the registration record consistent for a registered node.
    if (nodes[msg.sender].active) {
        nodes[msg.sender].nodeId = nodeId;
    }

    emit NodeIdBound(msg.sender, nodeId, nodeIdBoundEpoch[msg.sender]);
}

function resolveNodeId(bytes32 nodeId) external view returns (address) {
    return nodeIdToAddress[nodeId];
}
```

### Off-Chain (Ephemeral) Binding for Clients

Clients without on-chain registration MAY include a signed binding in their `StreamRequest` to attest a NodeId↔Ethereum-address mapping for the connection's lifetime. The node verifies the EIP-712 signature over `BindNodeId(nodeId)` by recovering the signer from the fixed 65-byte form and comparing it against the claimed address. A smart-account binding is rejected fail-closed, so a client binds and signs with an EOA; a Safe funder is served through a capability-delegated EOA `signer` instead ([ADR 024 § Off-Chain Signature Verification — EOA Recovery Only](024-account-abstraction.md#off-chain-signature-verification--eoa-recovery-only)). The verified address is cached for the connection's lifetime and acts as a gate, not as an attribution source: the node refuses a request whose voucher `signer` is not the bound address, before any bytes are delivered, since that signer's vouchers would fail verification against the address it authenticated as. The address a voucher must recover to is the capability-authorized `signer` for the pool ([§ PaymentPool](#paymentpool)). This ephemeral binding is not stored on-chain and is valid only for the session. Wire-format details are in [ADR 005](005-protocol.md#client-identity-binding).

### Binding Requirements by Role

| Role | On-chain binding required? | Rationale |
| --- | --- | --- |
| Node (registered) | **Yes** — `registerNode` binds `msg.sender` atomically and checks `ed25519Signature` (proves NodeId ownership) | Signed responses are attributed through the on-chain NodeId→address mapping; atomic binding eliminates gap; ed25519 proof prevents NodeId squatting |
| Client (opening a pool) | No — the pool `owner` and voucher `signer` fields are Ethereum addresses directly | Pool operations use Ethereum addresses, not NodeIds |

### Rebinding

A node or client can rebind their Ethereum address to a new NodeId by calling `bindNodeId`. The old NodeId→address mapping is deleted. This supports key rotation scenarios (e.g., compromised iroh key). Initial binding is handled atomically by `registerNode` and does not require a separate `bindNodeId` call.

## Decimal Handling

USDC uses 6 decimals; TOKEN uses 18 decimals. All payment amounts in the `incentive` crate use USDC base units (µUSDC). The voucher signing code uses raw base units — no decimal conversion in the signature path to avoid precision bugs.

**Voucher format:**

```
{poolId, signer, provider, amount, bytesDelivered, chainRoot, chunkPrice, signature}
```

During delivery over `cdn/client/v1`, `{signature, amount, chainRoot, chunkPrice}` are transmitted on the wire; the remaining fields are derived from stream context — `poolId` from the `StreamRequest`, `signer` the bound client key, `provider` the delivering node, and `bytesDelivered` the node's per-lane cumulative byte counter. The wire voucher also carries one unsigned field, `stream_bytes` (`u64`, the last field): the bytes of the lane's payment that it pays to the stream that carries it ([Credit Window](#credit-window)). Between vouchers the payer sends `ChunkPreimage { preimage, index }` — 33 bytes, unsigned, one per delivered chunk. See [ADR 005](005-protocol.md#adr-005-wire-protocol) for wire protocol details.

Full EIP-712 type definition and domain separator: [EIP-712 Voucher Signature](#eip-712-voucher-signature).

### Voucher Bytes-Delivered Field

`bytesDelivered` is a cumulative byte count signed alongside `amount`. It is the canonical served-bytes count carried in the `Voucher`, accrued in `pending` on each redemption, carried by the sweep to the governance-chain `FeeRouter`, and aggregated into `bytesPerEpoch[operator][epoch]` (where `epoch` is derived from `block.timestamp` at sweep arrival) — the trailing-window served-bytes accumulator consumed by `DecdnGovernor._getVotes` per [ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight) as the governance vote-weight source. Properties:

- **Cumulative, monotonic per lane.** Like `amount`, `bytesDelivered` is strictly non-decreasing across vouchers within a `(poolId, signer, provider)` lane, and a rollover folds the exhausted chain's bytes into the next voucher's cumulative. Redemption computes the byte delta against the lane's last redeemed cumulative.
- **Derivable from the fixed payment quantum.** `chunk_bytes` is a fixed 1 MiB and equals `BYTES_PER_MB`, so `chunk_price` is the MB-denominated `rate_per_mb`. Signers computing `amount` from `bytesDelivered` use `amount = ⌈bytesDelivered / 1_048_576⌉ × chunk_price` (1 MB = 1,048,576 bytes per [ADR 005](005-protocol.md#adr-005-wire-protocol)). The voucher carries the byte count directly so the contract does not re-derive it.
- **Extended by the chain at redemption.** A claim resolves over `claimedBytes = bytesDelivered + chainIndex × CHUNK_BYTES`, so bytes proved by preimage carry the same per-byte price obligation as bytes proved by signature ([Redemption and Close](#redemption-and-close)).
- **Accrued at redemption.** The paid-proportional byte count (`bytesPaid`) accrues in `pending` on each redemption; a fully-paid draw accrues the whole byte delta.
- **Cross-pool consistency.** A voucher signed for one pool, signer, and provider is bound by its EIP-712 typed data; `bytesDelivered` is part of that signed payload and cannot be replayed against a different lane.

No contract validates `bytesDelivered` against any oracle of physical delivery — the value is whatever the signer signed. The defense is twofold. **Structurally**, per-byte revenue requires real client USDC inflow rather than self-attested byte counts (a redemption pays only what the pool holds, and accrues paid-proportional bytes). **Quantitatively**, the `FeeRouter` credits vote weight only against the USDC it pays to the fee recipient (see [Rate-floor enforcement](#rate-floor-enforcement)), so a voucher cannot decouple a large credited `bytesDelivered` from a tiny `amount`. Both wash-trade revenue and vote-buying are bound by proportional real USDC ([ADR 036](036-served-bytes-voting-weight.md#adr-036-served-bytes-voting-weight)).

## Participation and Pool Interactions

Participation and the pools are independent by design. The operator deposit is TOKEN in `OperatorRegistry` on the governance chain. Pool funds are owner deposits in `PaymentPool` on a payment chain. This follows from the functional separation in [Consequences](#consequences): `PaymentPool` never holds or moves TOKEN and never reads `OperatorRegistry`, so participation never affects a redemption. Payment is never gated by participation ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)).

**Exit does not block redemption.** A node that is deregistered or lapsed keeps the revenue it already earned:

- Outstanding vouchers redeem normally. Owner funds are never trapped.
- `redeemMany` remains callable on any pool a node holds vouchers against. It checks pool and register state, not registry status. `closePool` / `reclaim` are unaffected on the owner side.
- A node that does not participate is outside the registry active set and the DHT, so requesters that discover nodes there do not find it. A requester that reaches it directly can still pay it.
