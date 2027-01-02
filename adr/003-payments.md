# ADR 003: Payment Model

**Date:** 2026-03-28
**Status:** Draft

## Context

Nodes deliver bytes and need to be paid for it. The payment mechanism must work at per-MB granularity without an on-chain transaction per delivery, and must give delivering nodes immediate protection against non-payment.

Three constraints shape the design:

1. On-chain transactions cost far more than one MB of delivery. Settlement must amortize across a whole payment relationship, never one transaction per MB.
2. One payer serves many nodes, and one payer may fund many independent signers (per-device or per-user keys). A model that needs one channel per `(payer, node)` pair, with one voucher signer per channel, makes the channel count the product of payers and nodes. A payer with many signers across many nodes then faces an impractical number of on-chain opens and locked deposits.
3. Node operators have real infrastructure costs (VPS, bandwidth, backend storage). Revenue denominated in a volatile governance token creates unacceptable P&L risk: a 10× price drop turns a profitable operator into a loss.

## Decision

Payments use **off-chain vouchers backed by a shared on-chain pool, denominated in the payment token**. The payment token is **USDC**, fixed at contract deployment (immutable constructor argument, 6 decimals). The text says "the payment token" for the pool-deposit, voucher and settlement currency, and names USDC only where a USDC-specific property is load-bearing.

One funded **pool** backs payments from **many independent capped signers** to **many nodes**. A pool is one deposit in the `PaymentPool` contract, opened once by its owner and reused. The owner pays every node from one pool and never opens a channel per node or per client.

The model uses two signed objects and an on-chain sharded register.

- **Capability.** The pool owner, or an issuer of the pool, signs it off-chain over `{ signer, spending_cap, pool_id, expiry }`. It authorizes `signer` to spend up to `spending_cap` from `pool_id` until `expiry`. It is **node-agnostic**: one capability is valid at every node.
- **Voucher.** The authorized `signer` signs it over `{ pool_id, provider, amount, chain_root, chunk_price }`. The signature names the signer, so no field does. It is **node-addressed**: it names the payee `provider`. `provider` is mandatory because `pool_id` does not encode the payee. Without it the contract could not attribute a payment or keep independent per-node ordering, and one node could redeem a voucher meant for another. `amount` is the cumulative settlement anchor. `chain_root` heads an optional hash chain that advances that anchor between signatures, and a `chain_root` of zero seals the voucher at exactly `amount` ([Hash-chain metering (PayWord)](#hash-chain-metering-payword)). `chunk_price` is signed so the claim arithmetic is fixed at signing time.

The mechanism operates at two tiers, both on the same pool primitive:

- **Client → node.** A client opens a pool and issues capped capabilities to one or more signers (its own key, or per-device or per-session keys it delegates). Each signer streams cumulative vouchers to the nodes it fetches from, and a node redeems its own vouchers on-chain.
- **Node → node.** When a node pulls content from another node (typically an origin-backed node), it pays from its own pool through the same voucher mechanism. The origin-backed node is paid wholesale. The pulling node recoups this by serving multiple clients from its cache at a markup.

One exception applies to both tiers. A node quotes zero to the peers in its `payment.free_peers` list: the operator's own nodes and gateways. A zero quote needs no pool, no voucher, no credit window and no redemption ([ADR 005 § Quote rules](005-protocol.md#quote-rules)).

A node redeems a voucher on-chain at any time while the pool is open. Redeeming a signed, monotone claim needs no dispute window ([Redemption and Close](#redemption-and-close)). The owner closes the pool to reclaim the unspent remainder. A redemption grace window (`disputeWindow`, a per-deployment immutable, 48 hours in the reference deployment) lets each node redeem outstanding vouchers before the owner reclaims. Reclaim returns the deposit minus the total redeemed across all lanes.

**Chain-agnostic.** The pool makes opens rare and moves them off the client's fetch path, so a pool open is not latency- or throughput-critical. The payment model assumes no specific chain and does not require fast or cheap opens. A payment chain is any chain that meets the admission rule in [Appendix: Governance Chain and Payment Chain Admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission). A payment chain holds `PaymentPool` and USDC only. It holds no TOKEN, reads no participation state, and has no governance. Each redemption pays the operator on the payment chain. The protocol share leaves by sweep to the governance chain ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)).

Key parameters:

- **Payment quantum.** `chunk_bytes` = 1 MiB delivered per meter tick, a fixed constant ([Chunk Cadence](#chunk-cadence)). A tick is a released hash-chain preimage, not a signature: one signed voucher opens a 255-chunk chain and a second closes it, so signatures are O(1) per transfer.
- **Minimum deposit.** The immutable `minDeposit`, dormant at 0 in the reference deployment. Deposit sizing is node-informed policy ([Deposit Economics](#deposit-economics)).
- **Fee routing.** Each redemption pays the operator `operatorBps` (90% in the reference deployment) in the same transaction. The remainder is the service fee. It accrues in the pool, and a sweep sends it to the governance-chain `FeeRouter`, which forwards all of it to the fee recipient ([ADR 026 § Fee split](026-tokenomics.md#fee-split), [FeeRouter Integration](#feerouter-integration)).
- **No fee discount.** The payment contract has no fee-discount mechanic. An operator's TOKEN pays only for participation ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)). TOKEN is not used for delivery payments.

### Capability delegation

The pool owner authorizes each voucher signer with a **capability**. The owner issues one capability for each key it authorizes: its own key, a per-device key, or a per-session key. Each signer draws against its own `spending_cap`. The sum of the caps can exceed the deposit, so one signer draws heavily while another draws nothing ([Deposit Economics](#deposit-economics)).

Delegation bounds the damage a compromised key does. The `spending_cap` bounds what that key authorizes. The `expiry` retires the key. The owner keeps sole control of `closePool` and `reclaim`, and the refund always goes to the owner.

**Issuers.** The owner can name other keys that sign capabilities for a pool. Capabilities are signed for each user download, so they need a hot key. An issuer is that hot key, and the owner key can stay cold. The owner calls `setIssuer(poolId, issuer)` to make a key an issuer. An issuer signs capabilities and does nothing else. It cannot close the pool, reclaim it, or receive a refund. An issuer is a fully trusted party: it can authorize spend up to the pool balance, and the contract has no per-issuer limit. An owner that wants a tighter bound keeps the pool small and tops it up often.

The owner calls `revokeIssuer(poolId, issuer)` to revoke an issuer. Revocation sets `issuerValidUntil[poolId][issuer]` to the current time plus `disputeWindow`. Until that time, a capability that the issuer signed stays registrable, so a node that served against it before the revocation can still redeem it. To rotate a key, the owner sets the new issuer and then revokes the old one. Both keys sign until the old key's deadline, so the contract keeps issuers in a mapping.

Every owner action (`openPool`, `setIssuer`, `revokeIssuer`, `closePool`) checks `msg.sender`, so a Safe or a hardware wallet can own a pool and delegate signing to an EOA or KMS issuer.

**Anyone can top up an open pool.** A top-up only adds to the deposit, and `reclaim` refunds the unspent rest to the owner. A hot wallet or a script can refill a pool while the owner key stays cold.

A capability is a spending authorization, and the signer chooses the payee. A signer can pay an address it controls, so an owner grants only a cap it accepts being spent at any payee. The cap is the complete bound. A rule that the payee differ from the signer binds nothing, because a signer meets it with one new address.

A `decdn gateway` holds capabilities for keys that it keeps, and pays for the requests of other clients with them. There, the key that signs a capability also signs its terms: whether it pays for any request or only for the requests on named hosts, and the sizes that it pays for. The gateway applies the terms before it pays. Nodes and the contract never see the terms ([Public HTTP Gateway § Scope](appendix-gateway.md#scope)).

**Registration keeps the larger value of each field** for each `(poolId, signer)`. Every capability that lands on-chain for a signer sets `cap` to the larger of the registered and the landed `cap`, and `expiry` to the later of the two. A capability that raises no field is a no-op. The owner is bound by the most generous terms it signed for a signer. An owner that wants separate budgets uses separate signers.

A node holds the terms of the capability that it was given. Its first redemption for the signer carries that capability, so the registration rises to at least those terms before any of its vouchers redeem. A node needs no read of the registration to protect its vouchers. A client that presents a narrower capability than it holds gets the narrower terms.

**Renewal.** An owner renews a client with a capability for a new signer key, or with larger terms for the key that the client has. A renewal for the same key replaces the capability that a node holds only if it lowers neither the `cap` nor the `expiry`. The node takes it whole: the two terms and the signature. The signer's earlier spend counts against the new `cap`. A capability with one larger term and one smaller term does not replace the held one, because the node holds one signature and can land only the terms that it covers.

### Deposit Economics

A pool is opened once and reused. There is no per-node, per-fetch, or per-client open, and no pool close on the client's fetch path. The on-chain footprint of a pool is one open plus occasional top-ups, independent of how many nodes it pays or how many signers it delegates. A node registers each new capability once, on its next redemption. Many clients collapse to one pool plus lazy per-`(signer, provider)` register slots for active pairs only.

**Deposit sizing is node-informed policy.** The pool is oversubscribable. Nodes keep the pool solvent by reserving a refundable minimum remaining deposit `M`: they stop serving before the balance reaches `M`, so the pool keeps balance for the claims that nodes have not redeemed, and what is left refunds to the owner ([Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)). The owner sizes the deposit to cover expected spend plus that reserve. A single user opens a small pool, authorizes the key its client derives for each data dir ([ADR 012 § Ethereum Key](012-client.md#ethereum-key-secp256k1)), and tops up when the pool is low. A client that fans out to many signers opens one larger pool and issues each signer a small capped capability.

**Size a buyer's deposit to at least 1.25 times what a node needs to serve.** A node opens a stream only while the remaining balance minus its floor `M` covers the price of one chunk. The recovery step of a buyer, a client or a node, sends no top-up while the pool lacks less than a fifth of its sized deposit ([Funding recovery](#funding-recovery)). Thus the balance can stay just above four fifths of the sized deposit. Four fifths of 1.25 is 1, so a deposit of 1.25 times (`M` plus the price of one chunk) covers the node at that balance. With a smaller deposit, a node can refuse a pool that the buyer does not top up, and the fetch then ends with "funding needed". The default sized deposit is 10 USDC and the default `M` is 1 USDC.

**The pool opens at its full sized deposit.** The pool is fully refundable, so opening below the sized deposit and enlarging later reduces no exposure. It only risks a stream running short. One deposit already backs payments to every node the owner fetches from.

**Top-up.** The owner adds funds with `topUp` when the balance runs low, rather than opening a second pool. A buyer that runs its pool short mid-fetch tops up and resumes at the paid frontier, so no delivered byte is skipped or paid for twice. A buyer adds funds in two places. The low-water refill runs when the buyer builds a lane on its pool: below a fifth of its sized deposit, the buyer tops the pool up toward the sized deposit. The refill reads only the buyer's own pool, so no node can start it. On a node's refusal, the buyer adds funds only through [Funding recovery](#funding-recovery).

**A node that buys writes its record before it sends funds.** A node keeps its pool in a local record, and it sizes each top-up from that record. If the record does not take the deposit of a top-up, the record stays low, and the node would send the same top-up again. Thus a node does these steps in this order for each `topUp` at a new nonce:

1. It reads `getPool`.
2. It commits the on-chain deposit to its record, also when the record already holds that deposit.
3. It calculates the shortfall from the record and the on-chain `totalRedeemed`.
4. It sends the `topUp`, if the pool needs one, and then commits the credited amount.

A node does all the steps again before a `topUp` that it sends after an `approve`, or after another transaction took the nonce. A recovery step sends and reads nothing of its own in these cases: the record already holds more than the deposit that the fetch last saw, a recovery step of another fetch is in flight, or the sized deposit is zero. It also shares a low-water refill in flight that sends a `topUp`. In two cases, it fails with no read: while the node waits for the outcome of an unconfirmed `topUp`, and while a `topUp` for another pool is in flight. In all other cases, it starts with this read. When the pool reads, the step never decides from the record alone that the pool needs nothing, because the record can hold less spend than the chain paid out. If the read or the commit fails, the node sends nothing. The node tries a failed read one more time. If the second try also fails, the recovery step ends with no error only when the record shows no shortfall that a recovery step tops up. The fetch then asks the upstream nodes again. A deposit that the chain holds and the record does not hold is thus credited one time, by the next top-up that the node considers. A node also commits a test write before it sends `openPool`, because a pool has no record until it opens. Two gaps stay, because a stopped node forgets a pending transaction. If a node stops while a `topUp` is pending, `getPool` does not show that `topUp` after the restart, and the node can send one more. If a node stops while an `openPool` is pending, the startup check does not show that pool after the restart, and the node can open a second one. The extra deposit stays in the node's own pools.

If `getPool` shows no record of the pool, the node reads it again after a short wait. If there is still no record, the node replaces the pool only when the node process has not itself confirmed it. A node process confirms a pool when it opens the pool, adopts it, or reads it from the chain as its own. For a confirmed pool, the RPC endpoint is behind, so the node sends nothing and opens nothing. A `topUp` reverts with `PoolNotOpen` for a closed pool, and also for a pool that the RPC endpoint does not show yet. After this revert, the funding task that sent the `topUp` reads the pool again by the same rules and sends no other `topUp`. A recovery step that waited for a refill with this result can then start its own funding task, which does all the steps from the start. The node replaces a confirmed pool only when `getPool` shows it `Closing` or `Closed`.

The chain itself can lose a pool, for example after a reorganization. The node does not replace that pool by itself, also after a restart. At startup, the node keeps the record of a pool that `getPools` does not list, because a wrong answer would cost it a funded pool. Other nodes answer `NotFound` for a pool with no on-chain record, and a recovery step starts only after an `Unfunded` refusal. The operator moves the buyer store aside. The node then adopts an open pool that it owns, or opens a new pool at the next cache miss.

#### Funding recovery

A serving node refuses a stream it will not serve at the requester's current funding with `Unfunded` ([ADR 005 § Open-time refusal classes](005-protocol.md#open-time-refusal-classes)). The refusal scopes to that node for the current fetch. A buyer acts on it only when no other source but a standby can serve: the candidate set is exhausted, rediscovery finds nothing new, the origins of the namespace do not serve ([ADR 012 § Origin fallback](012-client.md#origin-fallback)), and at least one candidate refused `Unfunded` ([ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail)). The buyer then runs one recovery step, if the progress rule allows it, and makes one more pass over the `Unfunded` candidates. Otherwise the fetch ends with "funding needed".

- **Self-funded pool owner.** The buyer tops up its current pool toward its sized deposit, plus its overdraft: the amount it signed past the on-chain deposit before a node's periodic solvency check stopped it. The buyer tops up only a shortfall of at least a fifth of its sized deposit, as the minimum below states. If the pool is `Closing`, `Closed`, or has no on-chain record that the buyer has not itself confirmed, the buyer opens a new pool at its normal deposit and runs the remaining work against it. Lanes key on the pool, and the buyer resumes the partial data it holds, so the second pass pays only for missing bytes. A buyer that lacks the USDC or the gas ends with "funding needed" at once.
- **Delegated signer.** The buyer cannot add funds. It checks its capability locally. If the capability is spent, expires inside the node expiry margin, or nodes refuse it, the buyer waits a bounded time for its application to swap in a new credential ([Capability delegation](#capability-delegation)). If none comes, the fetch ends with a typed "funding needed: new capability" outcome. If the capability still covers the work and nodes refuse `Unfunded`, the pool itself cannot pay, and the fetch ends with "funding needed: publisher pool". [ADR 039 § Client SDK funding signal](039-multi-source-parallel-fetch.md#client-sdk-funding-signal) defines the credential slot and the running-low signal.

**A buyer reuses its pool only while the pool is open.** A node answers a request on a `Closed` pool, or on a pool it has no on-chain record of, with `NotFound`. Before the first lane of a fetch reuses a stored pool, a client reads it, and adopts or opens another pool when the chain shows it `Closing`, `Closed`, or (after one short re-read, to absorb RPC lag) absent. A failed read keeps the stored pool. A node does not read its pool before a fetch. It reads the pool at startup, in its periodic reclaim sweep, and before each `topUp` at a new nonce. At startup, it drops a pool that is `Closing` or `Closed`, and adopts another open pool or opens one at the next cache miss. The sweep reclaims only the pool in the record, after its grace window. If the node replaced a `Closing` pool, the operator reclaims that pool by its id.

**A stream that ends early leaves no delivered byte unpaid.** The node sends a frame only when the stream's credit covers it ([Credit Window](#credit-window)). The stream's unused credit stays with the node, with one exception ([Credit Window](#credit-window)). The buyer queues the missing bytes again from its verified frontier, and the next stream pays for them.

**A further step needs verified progress.** The first recovery step of a fetch is always allowed. A further step is allowed only after the buyer received and BLAKE3-verified at least one new byte from any node since its last step. A node cannot fake a verified byte, so a node that refuses `Unfunded`, for a wrong reason or on a large private `M`, and serves nothing costs the buyer at most one recovery step. Each further step needs new verified bytes. A read that an application makes after a failed read counts as a new fetch. `M` is each node's own choice: a refusal on one node's floor does not move the buyer's deposit while any other node serves.

**A recovery top-up has a minimum.** The shortfall is the sized deposit minus the remaining balance, plus the overdraft. If the shortfall is below a fifth of the sized deposit, the buyer sends no transaction. It keeps an open pool, asks the `Unfunded` candidates again for a bounded settle time, and ends the fetch with "funding needed" if they still refuse and no new byte is verified. On a client, that error states that the client sent no top-up, and gives the remaining balance and the sized deposit. The buyer replaces a `Closing` or `Closed` pool at any shortfall. After a top-up restores the sized deposit, the balance must fall by a fifth of that deposit before the next top-up. Thus a long download on a small deposit still tops up as it spends. An overdrawn pool always passes the minimum, because its shortfall is more than the whole sized deposit. The minimum keeps the gas of a top-up small against the amount that it adds. It applies to a client and to a node that buys from another node. It sets the smallest useful deposit of each ([Deposit Economics](#deposit-economics)).

#### Minimum deposit

The contract stores `minDeposit`, an immutable minimum for the credited `openPool` deposit. The check reads the received balance delta, not the requested amount. An open below the floor reverts `BelowMinDeposit(received, minDeposit)`. `topUp` is exempt: the floor prices a new pool identity, not growth of an existing pool.

The knob is a Sybil defense. The per-pool reserve `M` bounds loss per pool, and an attacker escapes it by fanning out across many pools. With the floor armed, N concurrent pools lock at least `N × minDeposit` of capital. The deposit stays fully refundable, so the floor taxes locked capital, not a sunk cost. `0` keeps the knob dormant. The reference value is `0`. Pool spam under a dormant floor is bounded by gas and by real funds locked per pool.

#### Smart Account Support and Gasless Pool Opens

`PaymentPool` verifies the capability and the voucher with plain `ecrecover` over a compact signature, so both signers are EOAs ([Voucher signatures are compact, and their signers are EOAs](#voucher-signatures-are-compact-and-their-signers-are-eoas)). Every owner action checks `msg.sender`, so a Safe or other smart account can own a pool and delegate capability signing to an issuer key ([ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support)).

A pool is opened rarely and off the fetch path, so gas abstraction (an ERC-2771 relayer or an ERC-4337 paymaster) is an optional convenience targeted at production, not a hot-path requirement.

### Chunk Cadence

Delivery is metered in **chunks**. One chunk is `chunk_bytes` = **1 MiB (1,048,576 bytes)**, a protocol constant. No message carries it, no node advertises it, and governance does not move it.

**Why a constant.** A chunk is the unit one hash-chain tick pays for. The payer and the node convert a chain index into bytes with it. If the payer and the node held different values, one released preimage would be worth two different amounts. A change invalidates every voucher signed against a live chain, so it is a protocol-version change and not a knob.

**Why 1 MiB.** The payment token sets the floor. USDC has 6 decimals, so a chunk that prices below one base unit cannot be charged at all. `CHUNK_BYTES` equals `BYTES_PER_MB`, so a chunk prices to exactly the advertised per-MB rate: ten base units at the expected market rate of 10 base units per MB, and one base unit at the lowest payable rate. A 100 KB chunk rounds to zero at both rates. The meter cannot go finer than 1 MiB, and the token, not the hash, sets that limit. A partial chunk settles through a closing amount-voucher.

**`chunk_price` is `rate_per_mb`.** The payer signs that price into the voucher, which fixes it for the chain that voucher opens.

**The node MUST check the price it is being paid.** `chunk_price` is signed by the payer, and a preimage carries no price of its own. On every metering voucher the node MUST require `chunk_price` to equal its own quoted `rate_per_mb`, and reject `ChunkPriceMismatch` otherwise. A node's rate is fixed for its lifecycle, so this is a plain equality check. A sealed voucher meters no chunk and MUST carry `chunk_price = 0` ([The sealed voucher (zero-hash root)](#the-sealed-voucher-zero-hash-root)).

**The node checks the price of every proof.** A proof assigns bytes to its stream, and the lane must hold the price of those bytes in money that no stream has claimed ([Credit Window](#credit-window)). The payer and the node price each span as `ceil(bytes × rate_per_mb / 1 MiB)`, so an honest proof always holds the price, and the check has no tolerance. A voucher that advances the lane and falls short gets `Underpaid`: the node credits nothing and ends the stream. An honest payer gets `Underpaid` only when it signs from a ledger that trails the node's, so the rejection carries the node's watermark and the payer re-seeds from it ([ADR 005 § `VoucherRejected` semantics](005-protocol.md#voucherrejected-semantics)).

**The cadence does not bound the payer.** A node pauses a stream when the stream's credit cannot cover the next frame. The payer's [credit window](#credit-window) bounds how far payment runs ahead, and it is payer-local policy. The chunk is the meter's resolution, not the payer's exposure limit.

### Hash-chain metering (PayWord)

**A chain is not a second payment object.** A lane has one voucher, and its cumulative `amount` is the settlement anchor. The hash chain is an optional extension that advances that anchor without another signature. Redemption resolves both with one formula:

```
claimed = amount + chain_index × chunk_price
```

At `chain_index = 0` the formula returns `amount` and walks nothing. At `chain_index > 0` the node presents a **preimage** for the chunks it streamed past the last signature, and the contract walks at most `MAX_CHAIN_LENGTH` hashes to check it.

**Mechanics.** The payer draws a random seed `s` for the lane and commits `chain_root = keccak^255(s)`, where `N = MAX_CHAIN_LENGTH = 255`. It signs that root into the voucher. To pay for chunk `k`, the payer releases `keccak^(N−k)(s)`, ahead of the chunk, within its credit window. It stops when the bytes that arrive do not verify against the BLAKE3 root. The node hashes the released value forward until it reaches a value it already trusts. The root never travels on the wire, because the signed voucher already carries it.

**A tick costs one hash.** Accepting a preimage needs no signature, no acknowledgement, no round trip, and no durable write before the node sends the next chunk. A deeper preimage **is** the receipt for every chunk below it, because nobody computes the next preimage without the seed.

#### Two payment resolutions

A chain meters bulk delivery. A signature settles exact values.

| Path | Resolves | Exact to | Cost |
| --- | --- | --- | --- |
| Preimage | whole chunks past the anchor | `chunk_bytes` (1 MiB) | one hash |
| Voucher `amount` | any residual, including a partial trailing chunk | 1 USDC base unit | one signature |

A partial trailing chunk, or a transfer smaller than one chunk, settles through a fresh **amount-voucher**, redeemed at index 0. On a lane that meters no chain, the amount-voucher is sealed. On a lane whose chain holds reveals, the amount-voucher folds that chain and rolls to a fresh root ([Chain length and rollover](#chain-length-and-rollover)).

**The chain is the unilateral fallback. The amount-voucher is the cooperative close.** Signatures are O(1) per transfer plus one per rollover. A cooperative close redeems at index 0 and walks nothing. A node walks a preimage, at most 255 hashes, only when the payer vanishes mid-chain. The node redeems the strongest proof it holds, and cumulative `claimed − paid` accounting makes that choice idempotent.

#### The sealed voucher (zero-hash root)

A voucher on a lane that meters no chain has a zero chain section: `chain_root == 0`, `chain_index == 0`, a zero preimage, and `chunk_price == 0`. Those zeros satisfy the ordinary `keccak^k(preimage) == chain_root` check. At any higher index the check needs a value that hashes to `0`, which keccak preimage resistance makes infeasible. The voucher is therefore **sealed at its `amount`**. The node checks `chain_root == 0 ⟺ index == 0 ∧ preimage == 0 ∧ chunk_price == 0`. A real root is `0` only with probability 2⁻²⁵⁶, and a payer that drew such a seed redraws.

A voucher that carries a real root also settles exactly `amount` at index 0: the node submits the root as its own preimage. Both shapes reach "settle the signed amount" through the same check.

#### One chain per lane

A released preimage is a **bearer proof**. It names no payee. Its binding to a payee comes entirely from the voucher whose `chain_root` it satisfies. Two rules bind the **payer**:

- A signer **MUST** draw an independent, well-seeded random seed for every chain it opens.
- A signer **MUST NOT** reuse a root across providers, across pools, across its own sibling signers, or across the successive chains of one lane.

One root in two vouchers makes every preimage released to the first provider a valid extension of the second provider's voucher, so the payer pays twice for one tick. **There is no node-side rule.** Root reuse costs the payer and pays the node, so a node-side check protects nobody who would run it, and it would need an unbounded set of every root the node has seen ([Cross-lane preimage spend](#cross-lane-preimage-spend)).

The chain's scope is the **lane**, not the stream. Concurrent streams on one lane share one root and one index ([Concurrent Streams](#concurrent-streams)).

**The seed is 32 random bytes, held only in memory.** A signer draws it when the chain opens and drops it with the chain. There is no derivation, no master secret and no counter, so nothing persists and a second device holding the same key needs no shared state. This rests on one rule: a chain is only ever extended by the process that drew it.

#### Resumption folds

**A payer never restarts a chain it no longer holds in memory.** Crossing a process boundary, a device boundary, or a self-heal from a node's watermark bundle all take the same route: fold the frontier the node proved into a fresh signed `amount`, and open a fresh chain on a fresh seed. The fold is the rollover fold, with the frontier read from the node: `amount_old + verified_index × chunk_price`, `bytes_old + verified_index × CHUNK_BYTES`.

**The frontier a payer folds MUST be one it can prove.** A watermark bundle's `verified_index` is a number the node writes and no signature covers. The bundle also carries `tip`, the deepest preimage the node was handed. A payer MUST accept `verified_index` only when `keccak^verified_index(tip) == chain_root`, against the `chain_root` covered by its own signature on the bundle's anchor voucher.

Within a live process a sibling stream joining a lane whose chain the payer still holds re-anchors to that chain with a zero-delta voucher instead of folding, because folding there would supersede the siblings' in-flight reveals. The rule: if the seed is in memory, join the chain; if it is not, fold.

#### Chain length and rollover

The chain index is a `u8` on the wire and a `uint8` at redemption, so the index space is `0..=255`. Index 0 names the root and resolves to the voucher's own `amount`; it never travels the wire. Indices `1..=255` each add one `chunk_price`. `MAX_CHAIN_LENGTH = 255`, so a chain adds up to 255 MiB over its anchor. Index `k` reveals `keccak^(255−k)(s)`, and redemption checks `keccak^k(preimage) == chain_root`.

**The `uint8` type is the walk's only bound.** An index past the end of the chain cannot be encoded, so the on-chain keccak walk stops at 255 iterations with no range check. A wider index type would need an explicit bound, a contract change and a wire change.

**Rollover.** A payer rolls a chain when it exhausts it, and may roll earlier. The new voucher's `amount` is `amount_old + verified_index × chunk_price`, with a fresh independent `chain_root`. The index resets to 0. Folding less than `verified_index` discards value the node has proved. Folding more makes the payer sign for chunks whose preimages it has not released.

**An under-folding rollover is rejected, not salvaged.** An under-fold is a voucher that opens a chain other than the live one while the live chain has proved reveals, with an `amount` at or above the signed anchor but below the live claim. A voucher below the signed anchor, or a sealed voucher at exactly the signed anchor, is an ordering regression, not an under-fold. The node refuses an under-fold `UnderFold` and adopts nothing, and the rejection carries the watermark bundle. A payer under-folds only when it resumes from a watermark that trails the node's frontier. It folds the bundle and resumes.

### Credit Window

The credit window bounds how far payment runs ahead of delivered bytes. It is distinct from the refundable floor `M`, which bounds how far a pool can be drawn down before nodes stop serving it.

**The node delivers only what the stream has paid for.** A node sends a frame only when the confirmed payment on that stream covers it. The balance `paid − sent` on a stream is the stream's **credit**. When the credit cannot cover the next frame, the node pauses the stream and reads the payer's next proof. The node's exposure to unpaid delivery is zero. The payer sends proofs ahead of the bytes that they pay for, up to its **credit window**, so the proof round trip is off the delivery critical path. A new stream sends no byte until its first proof arrives.

The payment quantum is the billing granularity, not the delivery granularity. A payer that pays for one chunk at a time leaves the link idle for a round trip per chunk. A window of several chunks keeps the link saturated.

**The window is payer policy, and it ramps with verified delivery.** The payer's credit window toward a node is `min(pay_ahead_cap, max(chunk_bytes + chunk_group_bytes, (verified − loss_weight × lost) / pay_ahead_divisor))`. `verified` is the count of bytes that the payer has verified from that node, and `lost` is the count of paid bytes that the payer has written off there. The payer keys both on the node's operator address and persists them, so the ramp survives an iroh-key rotation, a new pool, and a restart. The floor clamps last. `pay_ahead_cap` is an amount in USDC that the payer converts to bytes at the node's quoted rate. A node that the payer has not used starts at the floor. The window depends on no node state.

**Credit belongs to the stream.** The lane's proofs are cumulative, so a proof states its share: each `ChunkPreimage` pays one chunk to the stream that carries it, and each `Voucher` carries an unsigned `stream_bytes` field. The node prices the share at the stream's quoted rate, and claims that cost out of the lane's money that no stream has claimed. It keeps one amount for this, `claimed`, in memory per lane. It credits the stream with the share only when `owed − claimed` covers the cost, where `owed` is the lane's `amount + verified_index × chunk_price`. So the credit of all streams on a lane never costs more than the lane paid, and no count of the lane's bytes is necessary. Credit does not carry from one stream to another. A lane that the node loads from disk starts with all its money claimed.

**A refusal that cost the node nothing returns the credit to the lane.** The payer treats a refusal class (`NotFound`, `Declined`, `Unfunded`) before any `ChunkData` as a refusal of its last proof, and it sends that proof again on its next stream ([ADR 005 § Admission](005-protocol.md#admission)). The node makes the stream's credit unclaimed before it sends the refusal in two cases: the stream claimed the fill and its pull never started, or the stream's only fill was its own pull from the node's own origin. A stream that attached to the fill of another stream keeps no refund, because that fill can have paid an upstream. Then the same proof pays for the next stream. The node keeps the proof.

**In all other cases the credit stays with the node.** A fill from another node can have paid that node before it fails. If the credit returned, a payer and an upstream that work together could make the node pay many times for one proof. The payer sends its proof again, and the node rejects it `AmountRegression` with the watermark bundle. The payer then re-seeds its ledger and continues ([ADR 005 § `VoucherRejected` semantics](005-protocol.md#voucherrejected-semantics)).

**A failed delivery is a write-off.** When a stream ends, the payer books the end once. If the node failed the delivery (a read fault, a stall under the throughput floor, a short delivery, a mid-stream refusal, a rejected proof, or bytes that fail their hash), the payer writes off `paid − verified` into `lost`. If the payer left (a cancel, a drop, a stop at a split), or the fault is local, it books no loss. `loss_weight` makes one lost byte cancel many verified bytes. The payer cannot prove a loss to a third party.

**A cache miss passes the credit upstream.** On a cache miss the node is the payer on its upstream leg ([ADR 037](037-regional-proxy-warming.md#adr-037-latency-driven-proxy-warming-for-regional-locality)). For one stream, it pays its upstream ahead only up to the credit that the stream holds, so a payer that leaves costs the node no USDC.

**Exposure is on the payer, and the payer bounds it.** The node keeps no ramp, no floor reservation, and no tally of a payer's abandoned streams. A fresh signer key gets nothing that it has not paid for. The payer's exposure at a node is its credit there. A node that keeps the credit, delivers corrupt bytes, or leaves takes at most one window from each stream. The direction follows identity cost: a node is a registered operator with a persistent address and a TOKEN deposit ([ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)), and a payer key costs nothing.

**Payer-local policy, floored at one chunk plus one chunk group.** `pay_ahead_cap`, `pay_ahead_divisor` and `loss_weight` are payer configuration, with no wire, governance or on-chain counterpart. `pay_ahead_cap` bounds the credit that the payer holds at one node across all its streams. A stream that holds less than one chunk group may always take one chunk past the cap. A preimage pays for a whole chunk, and the last byte of a chunk sits in a bao leaf of up to one chunk group (16 KiB), so the window is floored at one chunk plus one chunk group. Trust moves in one direction only: no rule lets a node extend more credit to a payer.

**Takedown latency.** The node runs the in-flight takedown check ([ADR 011 § Enforcement](011-content-takedown.md#enforcement)) before each send. A takedown that lands mid-stream stops delivery at the next frame.

**Defaults.** `pay_ahead_cap` defaults to the price of 64 MiB at the default node rate, `pay_ahead_divisor` to 2, and `loss_weight` to 20. To stay link-bound, a window covers `rate × RTT` plus one chunk: about 7 MiB at 100 MiB/s and 50 ms, and about 17 MiB at 150 ms. The cap is small in USDC on purpose: the sum of the windows that all payers hold at one node is what that node takes if it leaves the network.

**Durability.** The node advances a lane's watermark and chain index in memory as soon as it accepts a proof. There is no per-voucher acknowledgement on the wire. A crash can lose an unflushed watermark advance, which widens the frontier an honest stream resumes across but never lets a node collect a redeemed voucher twice ([Off-chain voucher state persistence](#off-chain-voucher-state-persistence)).

### Pool solvency and the refundable floor `M`

The per-signer cap gives **isolation, not solvency**. One signer drawing heavily while others draw nothing over-provisions the pool (`Σ caps > deposit`), so it can be drawn dry and the last outstanding vouchers eat the shortfall (the **tail**). Solvency is a **node serving policy**, not a contract invariant. The contract holds the deposit and pays `min(desired, remaining)`.

**Nodes serve partly blind, but only to other parties' vouchers.** Before redemption a node cannot see other nodes' outstanding vouchers against the same pool. A node is never blind to the pool itself: it confirms the pool on-chain before it serves.

**Admission confirms the pool on-chain.** Before a node admits the first stream on a pool it has not confirmed, it reads the pool's owner, remaining balance (`deposit − totalRedeemed`) and lifecycle once, and caches them. A repeat fetch on a confirmed pool does no read. A node never serves an unconfirmed pool on faith: a node that cannot reach the chain refuses an unknown pool `NotFound` and keeps serving confirmed pools. The node sends its admission reads in rounds, one round at a time. A round is a bounded number of batched calls that go out together. Thus a flood of unseen pools, signers or issuers costs one call per batch of keys, not one call per key. A round takes the reads of paying requesters first. A paying requester is one whose own lane on this node holds a claim above zero. A voucher that only opens a chain at zero does not count. The read of a paying requester waits for at most the round in flight, unless paying requesters alone fill the next round. An issuer read goes first only for the capability that the paying lane already holds, because a requester chooses the key that signs a new one. A requester that is new to the node shares the rest of the round with the flood. Nothing that it presents before the read proves that its pool exists. The node refuses a pool or signer read that no round takes within a bounded wait, also for a paying requester. A request with no verified client binding names no lane and is refused `NotFound` before any read. The node reads a signer only for a requester that holds a lane on this node or presents a capability signed by the confirmed owner or a confirmed issuer.

**A funding refusal names its class to the proven requester only.** A node that refuses on funding answers `Unfunded` to a requester that passed the lane-ownership proof (it holds a lane on this node or a verified capability for the pool), because that party already reads the pool's `remaining` and its signer's `{cap, expiry, spent}`. It answers `NotFound` to any other requester, so pool and signer state stay unmappable off the wire ([Discovery-open load](#discovery-open-load)). An `Unfunded` refusal on the floor tells the proven requester that `remaining − M` is below one chunk. We accept that inequality bound on the node's private `M`: searching it costs real deposits and is open only to a proven requester.

**Capability validity is an admission gate.** The node admits only when the stream's capability recovers to the confirmed owner or a confirmed issuer, and is unexpired. The contract registers the signer at redemption, not at admission.

**Admission confirms the signer's registration.** A node reads the signer's on-chain `{cap, expiry, spent}` at the payer's first proof, cached briefly. An unregistered signer has spent nothing. The node admits it only on a capability that the request presents and that the node can still register, also when the node already holds its lane. If the lane keeps an earlier capability instead, the node must still be able to register that one. Without a capability, the node refuses a requester that holds a lane `Unfunded`, and any other requester `NotFound`. If the issuer read fails, the node refuses `NotFound`. Thus an unregistered signer gets no new stream after the owner revokes its issuer. A registered signer continues until its `expiry`. A registered signer is refused `Unfunded` when the registration has expired, or when `cap − spent` cannot cover a serve floor, after raising each term to the presented capability that the node's next redemption lands. A signer's `cap` is shared across every provider, so a signer spent elsewhere is refused here.

**The mechanism: a refundable minimum remaining deposit `M`.** A node stops serving a pool once its on-chain **remaining balance reaches `M`**. The reserved `M` keeps pool balance for the claims that nodes hold and have not redeemed. What the claims do not need refunds to the owner at close. `M` is locked but returned, so it can be sized generously.

**A claim is safe only once it is redeemed.** `M` reserves pool balance. It does not reserve a signer's cap room, which every provider shares, and it does not bind an owner who pays itself from the pool. Redemption pays `min(desired, capRoom, remaining)`, so a claim can pay less than its value when another provider redeems first. The exposure is bounded for each signer at each node: about one redemption floor `t`, plus what the signer's streams add while the redemption lands. A node that wants less exposure sets a lower `t` and pays more gas.

**Node logic:**

1. Serve while remaining balance `> M`.
2. Batch-redeem a chunk of lanes once its aggregate unredeemed value clears a redemption floor `t`.
3. Stop serving at remaining balance `≤ M`.

A chunk is one `redeemMany` transaction. Every lane in a submitted chunk settles, so a dust lane rides along. A lane that accepts no voucher for half a redeem interval is idle, and an idle lane also redeems alone once its value reaches the payment chain's idle floor (`redeem_idle_floor_micro_usdc`, default 0.02 USDC, about nine times the gas of one first-time lane on Arbitrum One). When a lane redeems depends only on its value, its vouchers and the balance of its pool. The redeemer caps a transaction at `redeem_max_vouchers_per_tx` vouchers to stay under the block gas limit.

**The floors measure what a pool can pay, not what its lanes claim.** Before the redeemer deals lanes into chunks, it gives the remaining balance of each pool to the lanes of that pool, from the largest claim down. The value of a lane is what it gets. A lane that gets nothing waits for a later sweep.

The floor `t` trades gas for exposure: a larger `t` means fewer, fatter redemptions, and a larger unredeemed claim for each signer. **`M` protects the pool balance.**

**Sizing.** `M` reserves the proved-but-unredeemed tail, including the chain frontier: a lane metering a live chain can owe up to `MAX_CHAIN_LENGTH × chunk_price` more than its last signature shows. `M ≥ N · t` (fan-out `N` × per-lane threshold `t`). Equivalently `M = k · ρ · B · Δ`, where `ρ` is the price per bandwidth-time (`$0.00125` per Gbps·s at the `$0.01/GB` market rate), `B` is the maximum aggregate bandwidth the pool is defended against, `Δ` is the detection delay (how fast nodes notice the balance crossing `M`, chain-dependent), and `k ≈ 2` is a safety factor. The per-lane threshold is `t = ρ · V · Δ` for a lane serving at bandwidth `V`.

**A sufficient `M` removes the race for pool balance.** While `M` covers the unredeemed claims, the pool can pay each of them, so no node races another for the balance. The nodes still share the cap room of each signer.

**`M` is node policy, not a contract field.** Nodes enforce `M` by watching the on-chain remaining balance. A pool MAY declare its expected fan-out as an off-chain hint so the nodes serving it size `M` consistently.

**Mid-stream re-checks.** A node re-reads a live stream's state on a bounded wall-clock interval `T`, not at every voucher, and the interval is a term of `Δ`. Each interval it checks:

- **Pool solvency.** It stops the stream with `PoolExhausted` when the remaining balance less `M` cannot fund the next chunk. Per-stream throughput is bounded, so `T` bounds over-delivery on a drained pool.
- **Pool close.** It stops the stream with `PoolExhausted` when the pool is `Closing` or has closed, so the node keeps the whole dispute window to redeem. An owner who rotates a pool stops funding new capabilities on it and calls `closePool` after its streams end.
- **Signer cap.** It stops the stream with `SignerCapExhausted` when `held_cap − spent` cannot cover a serve floor. `spent` comes from the same folded on-chain redemptions, so the check adds no chain call. An unfolded pre-admission spend over-states headroom, which fails toward serving, and the admission check already refuses a spent signer.
- **Lane.** It stops the stream with `SignerCapExhausted` when the pool is open and the node has dropped the stream's lane ([Off-chain voucher state persistence](#off-chain-voucher-state-persistence)). The node redeems no voucher on a dropped lane. The node also makes the pool checks and this check when a proof arrives on a dropped lane, so the stream does not wait for the interval.

The on-chain `min(desired, capRoom, remaining)` stays the backstop for each.

**No per-relationship rate ramp.** A node does not throttle a pool based on its history. A first-time pool and an established pool follow the same rules, and a node sends what a stream has paid for from the first stream. Trust affects only redemption cadence (`t`).

**Residuals.**

- **Fan-out.** `M` covers the unredeemed claims only up to fan-out `N = M/t`. A pool fanned wider has a bounded tail. Each node's exposure to a fresh pool is only its own threshold `t`, and enlarging the tail forces the attacker to pull real bytes from proportionally many nodes. Sizing `M` for the expected fan-out closes this residual in the common case.
- **Self-dealing.** A client that also runs a node can serve itself below `M` and recover the deposit rather than spend it on honest service. It is unpreventable (no delivery oracle) but taxed by the protocol share. Escrow is un-yankable: reclaim waits for the grace window.

### Concurrent Streams

When multiple streams from the **same signer to the same node** run at once, they share that lane's **single chain and cumulative counter** (per `(pool_id, signer, provider)`). Streams to different nodes, or from different signers, are independent lanes. The rules within one lane:

1. **One preimage per whole chunk, per stream.** The payer releases one preimage on a stream for each whole chunk that it receives on that stream. Each preimage is the next index of the lane's one chain. A partial chunk at the end of a stream settles through that stream's closing voucher.
2. **One chain at a time, shared by every stream.** A stream that joins a live lane is anchored to that root and continues its index. It MUST NOT open a second root ([One chain per lane](#one-chain-per-lane)).
3. **Proof routing.** Vouchers and preimages advance one lane-wide claim, whichever stream carries them.

A cumulative voucher is order-free: a higher `amount` supersedes a lower one. A preimage carries no amount, so two rules place it.

**Rule 1: each stream anchors itself.** Each stream holds its own `(anchor voucher, chain_root, verified, tip)`, seeded when that stream receives a `chain_root` voucher. A preimage that arrives on a stream with no anchor is rejected `UnanchoredPreimage`.

> **On each stream, the epoch's `chain_root` voucher precedes that stream's preimages for that epoch.**

The payer sends a stream's root voucher immediately before that stream's first reveal. After a rollover, it sends the new-root voucher on **each** stream immediately before that stream's next reveal. QUIC orders messages within a stream, so a fast stream that has adopted `R₂` cannot invalidate a slower sibling still finishing `R₁`. The payer releases a reveal only under the root that the stream carries, checked under the lock that serializes its issuance.

A voucher at or below the signed watermark advances nothing and is **already satisfied** ([Voucher ordering](#voucher-ordering)), so re-sending a root voucher is free.

**A metering voucher pays no whole chunk.** The node pays each outstanding chunk of a stream from lane headroom: the lane's money that no stream has claimed. A reveal, a sealed voucher, and a voucher that settles a partial closing chunk take money from headroom. A voucher that carries a live `chain_root` does not take a whole chunk. It can fold a sibling's reveal that the node has not read, and taking the chunk would starve that sibling.

**A chunk stays owed until proofs pay all of it.** A voucher can pay less than a chunk. The node reads a limited number of proofs for one chunk. When the budget runs out first, it rejects the stream `AmountRegression` with the watermark bundle. After a stream's last reveal, the payer sends only that stream's closing voucher on it.

**A proof finds its whole share in headroom, or the node rejects it.** A proof that advances the lane pays its own share, so an honest one always finds it. A stale proof is a voucher at or below the signed anchor, or a reveal that folds nothing. An honest stale proof also finds its whole share, because the sibling proof that overtook it claimed only its own. A proof that finds less comes from a payer whose watermark trails the node's, for example after a restart that lost accepted vouchers. The node rejects it with the watermark bundle, takes nothing and credits nothing. The reason is `Underpaid` for a voucher that advances the lane, and `AmountRegression` for any other proof. The payer reseeds from the bundle and resumes.

**Rule 2: the deepest preimage wins, per stream.** On a reveal at `index`: if `index ≤ verified`, the node ignores it. Otherwise it accepts it when `keccak^(index − verified)(preimage) == tip`, and adopts it as the new `tip`. Placement is by index, not arrival order.

**The lane's claim is a maximum, never a sum.** The lane's claim is the largest of the highest signed `amount` and, for each anchored stream, `anchor amount + verified × chunk_price`. A rollover voucher already folds the retired chain, so a sum would count chunks twice. The payer is one process and serializes the chain index and the rollover decision under a local lock while bytes stream concurrently.

See [ADR 005 § Payment lanes and concurrent streams](005-protocol.md#payment-lanes-and-concurrent-streams) for wire-level details.

### Redemption and Close

**Redemption is the settlement primitive.** A node redeems its vouchers on-chain whenever it chooses, while the pool is `Open` or in the grace window. Redemption pays `msg.sender` and is final. It needs no dispute window, because a voucher is a signed, cumulative, monotone claim by a capped signer and a node redeems only its own lane. `redeemMany(batches[])` is the only entry point: one `{poolId, capabilities[], vouchers[]}` group per pool.

**The signer slot.** One storage slot for each `(poolId, signer)` holds the signer's registration and its first lane:

| Field | Type | Contents |
| --- | --- | --- |
| `cap` | `uint48` | the registered spending cap |
| `expiry` | `uint32` | the registered expiry |
| `spent` | `uint48` | the running **paid** total across all nodes, so the per-signer cap holds in aggregate without iterating lanes |
| `firstPaid` | `uint48` | the cumulative USDC paid to the first provider that redeemed; zero while no provider has |
| `firstTag` | `uint80` | the low 80 bits of the address of that provider |

A second mapping, `laterLanes[poolId][signer][provider]`, holds the cumulative USDC paid on each lane after the first. The paid cumulative of a lane is its **watermark**. It is monotone and per-lane. All state is written lazily on first touch.

A lane takes at most one new slot. The first redemption of a new signer writes one slot, not one for the registration and one for the lane. A signer that pays one node never uses a second slot, and a later redemption of its lane writes one slot.

**The slot bounds the terms.** A registration stores a cap above `2^48 − 1` base units (about $281 million) as that value, and an expiry above `2^32 − 1` (the year 2106) as that value. The capability signature covers the terms as signed. `firstPaid ≤ spent ≤ cap`, so the cap bounds each amount in the slot.

**Two providers can share a tag.** They then share the first lane, and the second is paid only above what the first took. To find an address that matches the tag of a given provider takes about `2^80` attempts. It moves no money without a voucher that the signer addresses to it, and a signer that wants to spend its own cap can pay any address it controls. Thus the attack gains nothing.

The chain adds no storage: `chainIndex` and `preimage` are calldata that the contract resolves and discards.

`capabilities[i]` registers the signer of `vouchers[i]`, so a node puts the vouchers that need a registration first. Per voucher:

1. **Bind the payee, resolve the claim, and recover the signer.** The contract applies `keccak256` to `preimage` exactly `chainIndex` times to get `chainRoot`. It rebuilds the EIP-712 hash with that root and with `msg.sender` as `provider`, and recovers the signer from the signature. A voucher signed for another node, a preimage from another chain or any other wrong field recovers a key that holds no registration. The claim is `claimed = amount + chainIndex × chunkPrice`.
2. **Register the signer, or raise its terms.** When a capability rides with the voucher, raises `cap` or `expiry`, and has a non-zero `cap` and a future `expiry`, the contract verifies that the owner or an issuer signed it for the recovered signer. It keeps the larger value of each term. `spent` does not change. Any other capability is a no-op, and its signature is not checked.
3. **Check expiry.** Skip if `block.timestamp >= expiry`. This is the only time bound that gates settlement ([Revocation](#revocation)).
4. **Compute the payable amount.** With `w` the lane watermark: `desired = claimed − w`, `capRoom = cap − spent`, `remaining = deposit − totalRedeemed − (earlier vouchers in this group)`. Then `paid = min(desired, capRoom, remaining)`.
5. **Pay, or skip.** If `paid == 0` the voucher pays nothing and the batch skips it. A capability that raised the signer's terms still lands. Otherwise the call advances `w`, `spent` and the group's `totalRedeemed` by `paid`.

**Partial redemption is retry-safe.** The watermark tracks the amount **actually paid**. When a drained pool covers part of `desired`, re-presenting the same voucher after a top-up collects the rest. Because payment is `claimed − paid`, replay is automatic: a stale claim (a lower `cumulative`, a shallower `chainIndex`, or a superseded chain) computes `paid == 0`. No signer can cause more than `cap` USDC to leave the pool, and the pool never goes negative.

**Rollover is safe because payment is cumulative.** A node refuses a voucher that folds less than the index it has verified ([Chain length and rollover](#chain-length-and-rollover)), so it never holds a retired chain alongside a live one. Redeeming a superseded chain after a newer one pays 0.

**Batch settlement.** A group names its pool once, so its status gate, its `totalRedeemed` write and its one `PoolRedeemed` event are per pool, not per lane. Every voucher pays `msg.sender`, so after every group the call pays `msg.sender` its `operatorBps` share of the batch total once and adds the rest to the fee total `unsweptFees`. An all-empty batch writes nothing.

**A bad claim is rejected, not reverted.** The call skips an invalid entry and reports it in one `ClaimsRejected(provider, items[])` event, each item `{poolId, index, reason}` in input order. `index` is the position in the `vouchers` of the group. A wrong field changes the key that a voucher recovers to, so the position, not the signer, tells the node which claim failed. The reasons:

- `PoolClosed`: the pool is `Closed`, or `Closing` at or past its dispute deadline. The call skips the whole group, its capabilities included.
- `InvalidCapabilitySignature`: the capability is not signed for the key its voucher recovers to, by the owner or a key the owner ever made an issuer. The voucher still redeems when that key already holds a registration. A revoked issuer past its deadline is not a rejection: its capability registers nothing and gets no item.
- `InvalidVoucherSignature`: no capability rides with the voucher, and it recovers to no registered signer for `msg.sender`; or its signature is malformed.

A transient-empty voucher (drained pool, stale claim, expired or unregistrable capability, or cap reached) is not a rejection. `redeemMany` pays only `msg.sender`, so a bad entry harms only the node that submitted it. A revert that is not about one entry, such as a failed operator-share transfer, reverts the whole call.

**Close and reclaim.** Close returns the owner's unspent remainder. The owner submits no vouchers on any node's behalf, so a close can never understate a node's earnings. `closePool(poolId)` (owner only, `Open` pools) sets status `Closing` and `disputeDeadline = block.timestamp + disputeWindow`. Nodes still redeem during `Closing`. After `disputeDeadline`, anyone calls `reclaim(poolId)`, which transfers `deposit − totalRedeemed` to the owner and sets status `Closed`. A node that has not redeemed by the deadline forfeits its outstanding vouchers. **A pool does not expire.** The money layer has no maximum duration and no time-triggered reclaim. A node's only deadlines are the grace window and each signer's capability `expiry`.

### Revocation

The contract cannot tell a voucher for rendered service from one for future service, because there is no delivery oracle. A mechanism that refuses a validly signed voucher therefore risks stealing service a node already delivered. There is **no redemption-gating epoch** that the owner can bump. Revocation is the capability `expiry`.

The node knows `expiry` in advance, so this gate is safe. The node stops accepting a signer's vouchers and preimages before `expiry`, with a margin of one redeem interval plus a landing slack of 120 seconds. When the margin starts, the lane's claim is final, and the node starts a redeem sweep one second later. A diligent node therefore holds no voucher it cannot redeem.

A short-TTL `expiry` retires a compromised key on its own. Only a capability from the owner or an issuer raises a registration, so the key cannot extend its own expiry. Until then, the pool balance and the per-signer cap bound the loss. No on-chain action stops spending at once: `closePool` moves no funds, and `redeemMany` accepts capabilities and vouchers on a `Closing` pool until `disputeDeadline`.

**Key rotation.** The owner calls `setIssuer` for the new key, moves signing to it, then calls `revokeIssuer` for the old key. A node takes no new capability from a revoked issuer. A capability that the old key signed before the revocation stays registrable until the deadline. Registered signers keep their `expiry`.

**Compromised issuer key.** The attacker can register signers at any cap up to the pool balance until the deadline. The owner, in this order: stops every process that tops up the pool; calls `revokeIssuer`; opens a new pool with a new issuer and moves signing to it; calls `closePool` on the old pool. The loss is bounded by the pool balance and the caps of the registered signers. An owner limits the exposure in advance with a small balance, frequent top-ups, and small, short-lived capabilities.

**Detection.** The owner keeps a record of every capability it or its issuer signs. The contract emits no registration event, but `PoolRedeemed` lists each paying signer and `getAuthorization` returns its terms. A monitor flags a paying signer that is not in the record, or a registered term above the record.

**Compromised owner key.** The owner can close the pool and receive the refund, so a compromised owner key loses the whole pool. A Safe or a hardware wallet owner reduces this risk.

There is no per-key stop-serving signal. Vouchers under a refused key stay redeemable, so a node that ignores such a signal still gets paid, and the owner cannot depend on it.

**Rate setting is up to each node.** Nodes advertise their `rate_per_mb` in every signed `StreamResponse`, so the requester sees the rate before it commits a voucher. There is no governance ceiling. A requester refuses a rate above its own price limit as local policy ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)). A client has a limit of 20 micro-USDC per MB by default. This is twice the default node rate, and about $0.019 per GB. Its user can set another limit, and the wire constant `MAX_RATE_PER_MB` bounds the field. Origin-backed nodes bear backend costs and set the effective price ceiling for any blob they hold. Cache-only nodes compete below it.

### Off-chain Voucher Rejections (Wire Encoding)

A node rejects a payment proof (a `Voucher` or a `ChunkPreimage`) off-chain, before any gas is spent, **in-band** as a `StreamError` carrying `VoucherRejected { reason }`. This moves the stream `Streaming → Failed` without a QUIC stream reset, unless the client leaves no room for the message ([ADR 005 § Stream Lifecycle State Machine](005-protocol.md#stream-lifecycle-state-machine)). Proof validation fires only after `StreamResponse { ok: true }`, so payment rejections never use the open-time refusal classes. Some reasons spare a doomed on-chain redemption. Others are the node's own ordering guards, where on-chain redemption would pay 0. The reason enum, the watermark bundle and the per-reason recovery are canonical in [ADR 005 § VoucherRejected semantics](005-protocol.md#voucherrejected-semantics).

## Consequences

### Positive

- One pool is opened once and reused. On-chain cost is one open plus occasional top-ups, independent of how many nodes it pays and how many signers it delegates. A node serves on the first paid byte with no open round trip on the fetch path.
- USDC denomination gives node operators predictable unit economics, with no exposure to TOKEN price movements.
- The voucher is the payment receipt and the BLAKE3 hash is the delivery receipt. The signer does not pay for bytes that fail verification, and the node stops delivering when proofs stop.
- A meter tick costs one keccak instead of one secp256k1 signature. A multi-gigabyte transfer needs a handful of signatures, and the node needs no acknowledgement, no round trip and no durable write between chunks.
- Maximum risk per chunk (1 MiB) is $0.00001 at the market rate and $0.001 at the wire ceiling rate.
- One fungible deposit backs every node. Wallet-less signers (ephemeral keys with a delegated capped capability) never touch the chain.
- Market-driven rate setting replicates profitable content without a coordination protocol.
- `PaymentPool` never reads `OperatorRegistry`, so participation never affects a redemption, and each contract's audit surface stays bounded.

### Negative

- Solvency is not a contract invariant. It relies on nodes reserving the refundable floor `M`, which self-interest enforces.
- A claim is safe only once it is redeemed. `M` covers pool balance up to fan-out `N = M/t`, and it does not cover signer cap room. The exposure is about one redemption floor for each signer at each node. Self-dealing is taxed by the protocol share.
- Revocation is future-only: a short-TTL `expiry`, not an on-chain switch that voids earned vouchers.
- Close and reclaim finalize per `(signer, provider)` lane over the grace window.
- A released preimage is a bearer proof. A payer that reuses one `chain_root` across lanes pays twice for one tick, and only the payer's own seed discipline prevents it ([Cross-lane preimage spend](#cross-lane-preimage-spend)).
- The chain and the vouchers hold money and no byte count. A payer that loses its records restores the amount of a lane from the node's rejection ([A lane with no record](#a-lane-with-no-record)), and loses its own count of the bytes that it bought.
- A returning lane costs less gas for the first provider that redeemed for its signer than for each later one.
- The meter cannot go finer than 1 MiB, because USDC's 6 decimals cannot price a smaller tick.
- Clients must hold the payment token and the chain's native gas currency.
- A node can quote a different rate on a later stream. The client sees each quote before it pays and signs that price into each voucher ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)).
- USDC is issued by Circle, which can freeze addresses or blacklist the contract. This counterparty risk is accepted.

## Attack Vectors

### Client-side

#### Voucher withholding

A client takes bytes and does not pay for them. The client pays before it receives, so it cannot. The node sends a frame only against payment already on the stream ([Credit Window](#credit-window)), and every stream, key, pool and reconnect starts with zero credit. The node's remaining exposure is a proof that does not redeem, which [Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m) bounds.

#### Owner reclaims before a node redeems

The owner closes and reclaims before a node redeems. The grace window covers an online node ([Redemption and Close](#redemption-and-close)). Node defenses:

1. **Periodic redeem sweep.** A node redeems on a fixed interval capped well inside the grace window (at most 6 hours against 48 hours). The sweep folds `PoolCloseInitiated` into its solvency view. On a `Closing` pool it skips a lane whose pool is drained or whose dispute deadline falls within the landing slack, because a late `redeemMany` reverts the whole batch. It skips a lane whose capability has expired or expires within the landing slack. It does not force sub-threshold dust through.
2. **Expiry margin.** The node sweeps a lane when the lane turns idle after its margin starts ([Revocation](#revocation)). A restarted node counts every lane as idle and sweeps one idle period after start. A value below both the redemption floor and the idle floor until expiry pays the node nothing; this bounds what a pool owner can take per capability per node to about the gas of its redemption ([#2836](https://github.com/decdn/decdn/issues/2836)).

A node offline for the full grace window forfeits its unredeemed vouchers.

#### Discovery-open load

A client sends discovery opens at high frequency to map the network or exhaust node resources without paying. A discovery open is an ordinary `cdn/client/v1` stream, so the per-peer request rate limit bounds each peer before the node reads the request ([ADR 005 § Request rate limiting](005-protocol.md#request-rate-limiting)). The node keys no limit on client IP, and no limit is shared between peers. A participating operator that asks for a missing hash gets an answer at once, with no upstream work ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). The node runs no chain read until the first voucher and takes no pin until the first credit, and a stream with no voucher ends about 2 s after its answer ([ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams)). Discovery answers are public by design ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)).

#### Pool oversubscription (one deposit backs many nodes)

One deposit backs vouchers to many nodes by design, so the owner can commit more voucher value than the deposit covers. This is bounded: redemption pays `min(desired, capRoom, remaining)`, so payouts never exceed the deposit; the per-signer cap isolates signers; and each node stops serving at its reserve `M`, which covers pool balance but not signer cap room ([Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)).

### Node-side

#### Data withholding

A node takes payment and does not deliver. The loss is the stream's credit: at most one [credit window](#credit-window) per stream, and one chunk plus one chunk group at a node the payer has not used. The payer writes the loss off against the node's operator address, and `loss_weight` cancels the window the node had earned. A new NodeId under the same operator address keeps that record. A new operator address needs a new TOKEN deposit ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)). Non-delivery is not provable on-chain. A disconnect strands at most one window per stream, and the payer books it as a failed delivery.

#### Cross-lane preimage spend

A signer reuses one `chain_root` across two providers, so node B claims chunks that node A delivered. The payer causes it and the payer pays for it, bounded by `MAX_CHAIN_LENGTH × chunk_price` per extra lane and by its `cap`. No node and no contract can see it. The defence is the payer-side rule in [One chain per lane](#one-chain-per-lane). Presenting one node's voucher at another achieves nothing: the contract rebuilds the hash with `msg.sender`.

#### Corrupted delivery

A node serves bytes that do not match the BLAKE3 hash. The client verifies each chunk group as it arrives ([ADR 002](002-content-addressing.md#adr-002-content-addressing), [ADR 005](005-protocol.md#adr-005-wire-protocol)), stops paying at the first group that fails, and goes to another node. The loss is at most one [credit window](#credit-window), written off against the node. No on-chain machinery is needed.

#### Rate bait-and-switch

A node quotes a low rate, then asks more for the bytes. The client signs the price into each voucher, and the node refuses a voucher whose `chunk_price` is not its quote (`ChunkPriceMismatch`) or that pays below it (`Underpaid`) ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement)). Each lane's rate ceiling is the node's first verified quote in the fetch, so a higher later quote leaves the node out of the fetch.

#### Redemption front-running

A node front-runs an owner's close with its own redemption. This is the intended path. Redemption pays only up to the voucher the signer signed, under the per-signer cap.

#### Third-party forced close (DoS)

`closePool` is owner-only, and redemption rebuilds the voucher hash with `msg.sender`, so a third party can neither start the grace window nor redeem another node's lane. QUIC transport (TLS 1.3) protects vouchers in transit.

#### Redemption while the pool is Open (no dispute window)

This is the ordinary settlement path. A signed cumulative voucher from a capped signer has nothing to dispute: the node draws at most what the signer committed, under the cap and the pool balance, and a stale voucher pays 0. A compromised signer key can authorize claims up to its `spending_cap`, retired by its `expiry` ([Revocation](#revocation)). The watermarks, `spent` and `totalRedeemed` only increase, so nothing is paid twice, and the owner's reclaim `deposit − totalRedeemed` is never negative. Redemption timing has no effect on vote weight ([ADR 036](036-capacity-voting-weight.md#adr-036-capacity-voting-weight)).

### Network-level

#### Eclipse attack

An attacker surrounds a client with malicious nodes. BLAKE3 verification catches corruption regardless of the node set. The DoS variant is resolved by multi-source bootstrap ([ADR 012 § Bootstrap and Trust Model](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)).

#### Sybil nodes

An attacker funds many participating nodes to dominate discovery answers. Each identity pays the burn for at least its floor capacity every epoch it participates ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)), so a fleet's cost grows with its size and with time. Governance steps `k` to hold the seat cost near its target and can raise `minDeclaredMbps` within its bounds ([ADR 042 § k](042-participation-and-capacity-burn.md#k)). A node that pulls from another node selects it by `rate_per_mb × rtt_ms × (1 / max(reputation, 0.1)²)` ([ADR 001](001-network.md#node-selection-algorithm)). A client takes the nearest holders within its price limit ([ADR 039 § Source set and selection](039-multi-source-parallel-fetch.md#source-set-and-selection)). So a fleet also requires real, well-placed, competitively priced hardware that builds reputation over time.

#### Rate-fixing cartel

Colluding nodes hold rates high. Origin-backed nodes set the price ceiling and are always a fallback. A client never pays more than its price limit, so a cartel that asks for more gets no traffic from a client with the default limit. A node outside the cartel that asks for less wins the pulls of other nodes, which rank by rate. A client ranks the nodes within its limit by path RTT. The cache-only role is permissionless, and cache delivery is interchangeable with origin delivery for the requester ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)).

#### Content withholding

A node answers `ok: true` but refuses to serve. **Withholding is not an offense.** Operators may take content offline, and a penalty for availability creates perverse incentives. Publishers who want fault tolerance seat several origin operators per namespace ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)), and nodes that fail to deliver lose reputation and selection. The stream pin ([ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams)) is a separate, mechanical guarantee for paid streams.

#### Replay attack on vouchers

EIP-712 typed data over `{poolId, provider, amount, chainRoot, chunkPrice}` binds a voucher to one pool and payee, the signature binds it to one signer, and the domain binds it to one chain and one `PaymentPool` deployment ([EIP-712 Voucher Signature](#eip-712-voucher-signature)). The contract settles one token fixed at deployment. Cumulative accounting makes a resubmitted voucher pay 0. A released preimage is worth nothing outside the lane whose voucher names its root ([Cross-lane preimage spend](#cross-lane-preimage-spend)).

#### Off-chain voucher state persistence

The on-chain protections bound only what the contract accepts. A node that held voucher state only in memory would, after a restart, re-accept an earlier voucher and serve the bytes again.

A node holds each lane's watermark `(last_amount, chain_root, verified_index, tip)` per `(poolId, signer, provider)`. Storing `tip`, the preimage bytes, makes the chain frontier redeemable after a restart. Per-stream anchors are in memory only. The node MUST advance a lane's watermark as soon as it accepts a voucher or a preimage, before it delivers further bytes. A lane loaded from disk starts with all its money claimed. An absent entry equals a [lane with no record](#a-lane-with-no-record). A record exists once the node registers the lane from a verified capability.

The node drops a lane's entry in these cases:

- The pool is `Closed`.
- The lane is dead: the pool will not register its capability. After a `redeemMany` that carried the lane's capability lands, the node reads the signer's authorization. If the pool did not reject the claim and holds no registration for the signer, the lane's capability cannot pay any voucher. The usual cause is an issuer past its revocation deadline. A capability that expires before the redemption lands is the other cause. This drop gives up a claim of any size.
- The lane has paid nothing and passes a fixed age. Such a lane holds no voucher, or only vouchers that open a chain at zero. Its age counts from registration, and a lane loaded from disk has already passed it. Without this drop, one signer per request grows the store without bound. The node keeps such a lane while a stream uses it.

The node keeps a fully redeemed lane until its pool is `Closed`. The entry is the node's guard against a replay, and it holds the voucher that lets the node prove the lane's watermark to the payer.

The node drops a lane of a `Closed` pool and a dead lane even while a stream uses it. The node then takes no voucher and no preimage from that stream. The stream stops at its next proof or at its next mid-stream re-check, whichever comes first ([Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)).

The node also caps its dust lanes at 16,384 for each `PaymentPool` contract. A dust lane owes more than zero and less than the idle floor, it is idle, and it has no recorded redemption. The node applies the cap after a redemption sweep that finishes without a chain fault, so each dropped claim had a chance to redeem.

- The node first drops the claims that it cannot collect: the capability has expired, the pool cannot pay, or the pool refused the claim.
- The node then drops the lowest claims.
- The node keeps a lane while a stream uses it.
- The node gives up the claims that it drops. If a client replays the vouchers of a dropped lane, the node serves their bytes again. Each drop costs the node less than the idle floor.

The node mirrors the in-memory watermark to disk on a background timer. A crash between flushes loses at most one interval of **frontier** advance, which is safe: the node forfeits value it had earned, and an honest payer's next voucher carries a higher cumulative. The node MUST flush the store before every on-chain redemption, so the on-disk watermark is at least what it submitted. While it keeps the lane, it never re-serves redeemed bytes for free. The one exception is the shutdown sweep, which redeems from memory when the flush fails: to give up the claim costs more than to serve its bytes again. The on-chain watermark can then be past the on-disk watermark.

A failed background flush rejects no voucher. The node counts it. What follows depends on the fault:

- **A record does not encode.** The node keeps the lane for the next flush and goes on.
- **The storage fails.** The store refuses every later write until a new process opens it, and each voucher that the node accepts is in memory alone. The node shuts down in the normal order, with the shutdown sweep, and exits with an error ([ADR 040 § A dead store stops the node](040-cache-policy.md#a-dead-store-stops-the-node)).

A fault while advancing the in-memory watermark itself MUST NOT deliver further bytes for that voucher. The node aborts the stream cleanly with no voucher-rejection reason, and the client resends the same voucher on a fresh stream.

No positive voucher acknowledgement travels the wire. The node's continued delivery is the acknowledgement.

The voucher state binds to one `PaymentPool` deployment, the `(chainId, verifyingContract)` pair of the voucher domain. A pool id repeats across deployments, so every key in the store starts with the deployment. A lane of one deployment never takes over a lane on another, and the node never redeems one deployment's signatures against another contract. When the node stops accepting a pool, its rows stay and come back into use if the pool is accepted again.

#### A lane with no record

Either side can lose its record of a lane. On-chain redemption pays only what a voucher adds to the paid amount, so a voucher at or below that amount pays nothing. The node is the one that loses by it, so the node makes the check.

**The payer starts the lane at zero.** It reads nothing from the chain before its first payment. Its first voucher is correct on a lane that was never paid, which is the usual case. In all other cases, the node rejects that voucher, and the payer recovers from the rejection ([ADR 005 § `VoucherRejected` semantics](005-protocol.md#voucherrejected-semantics)).

**The node starts the lane at what the chain paid on it.** Before it registers a lane that it has no record of, it reads the lane's paid amount, when the signer's authorization shows spend. A signer with no spend has no paid lane, so its lane needs no read. The read is an admission read with the same rounds and the same bounded wait ([Pool solvency and the refundable floor `M`](#pool-solvency-and-the-refundable-floor-m)). If it fails, the node registers no lane and refuses `NotFound`.

All of the paid amount is claimed, so it is no credit for a stream. The node holds no voucher for it, so it never redeems the amount and does not count it as unredeemed. Until the lane accepts a voucher, the node rejects `AmountRegression`, with no watermark bundle, each voucher that is below the paid amount, and each voucher that does not pay for its bytes on top of it. It accepts a voucher at exactly the paid amount as the anchor of a stream.

#### Quantum-capable attacker

An attacker with a large quantum computer derives a secp256k1 private key from its public key, and every signature reveals the public key of its signer. **The payment path does not resist this attacker.** Requests show the keys to nodes, also to nodes that the client asks and does not pay. Each redemption then publishes the capability and the voucher signatures in its calldata, where everyone sees them. The loss for each key is:

- **Issuer key.** Each request of a delegated client carries the capability, which shows this key. The attacker signs a capability for its own signer, pays its own address, and drains every pool that names the issuer. The loss is the balance of those pools and each later top-up, until the revocation of the issuer takes effect ([Revocation](#revocation)).
- **Owner key.** The capabilities that the owner signs show this key as they show an issuer key. An owner that is an EOA also shows it in each transaction, so a cold owner key is not a hidden one. The attacker drains or reclaims every pool of the owner and takes what the owner's account holds.
- **Capability signer key.** The client binding in the first request on a connection shows this key, before any payment. The attacker signs itself a voucher. The loss is the rest of the cap of each capability for this key, renewals included, until its `expiry`. A client's default lane key has no cap and no expiry, so its loss is the balance of every pool that authorized it ([ADR 012 § Identity Lifecycle](012-client.md#identity-lifecycle)).
- **Operator key.** Each `StreamResponse` shows this key, and discovery answers are free. The transaction that registers the node shows it too. The attacker controls the operator's account: its earnings, its TOKEN deposit, its NodeId claim, and the pool that pays for the node's own cache misses. It also signs origin attestations in the namespaces where the operator holds a seat, until that seat is removed. A seat follows a migrated operator to its new address, so the removal names the address that holds the seat.

**New deCDN signatures alone do not stop this attacker.** Operators, and owners that are EOAs, authorize their transactions with the same curve. A smart-account owner can use another scheme, but its pool still accepts secp256k1 capabilities and vouchers. The defence needs two parts: the payment chain and the governance chain authenticate accounts with a post-quantum scheme, and the pools move to a `PaymentPool` that verifies one.

**The formats reserve no room for a second scheme.** `PaymentPool` is immutable and verifies secp256k1 only, so a new scheme for capabilities and vouchers always needs a new deployment, with its own signature domain. The scheme takes its own token prefix and wire format. Each owner closes its pool, waits for the grace window, reclaims the rest and opens a new pool. An unused scheme field protects nobody before that.

**The migration must end before the attack is practical.** A `Closing` pool accepts capabilities and vouchers until its grace window ends, so an attacker can still drain it. To close a pool after that day is not a safe recovery.

**The hashes need no change.** BLAKE3 content addresses and the keccak-256 hash chain keep about 128 bits of preimage resistance against a quantum search. The attacker cannot forge content or a preimage.

**NodeIds are Ed25519 keys, which this attacker also breaks.** It can impersonate any node or client on the network. That alone moves no funds, because a NodeId key signs no voucher and no capability.

## Contract Interfaces

### PaymentPool

The `PaymentPool` contract holds payment-token pools on a payment chain. The USDC address is an immutable constructor argument.

**Pool state.** A pool holds `owner`, `status` (`Open`, `Closing`, `Closed`), `disputeDeadline`, `deposit` and `totalRedeemed`. The signer and lane state is in [Redemption and Close](#redemption-and-close). `poolId = keccak256(abi.encodePacked(owner, poolNonce))`, where `poolNonce` is the monotone per-owner counter `ownerPoolNonce[owner]`. `openPool` reads the nonce, derives `poolId`, then increments it, so an owner pre-computes its next `poolId`. Neither `provider` nor `signer` is an input: a pool is bound to no payee and no signer.

**Roles.**

- **`owner`, the funder.** Transfers the deposit in, receives the reclaim, owns the `poolNonce` sequence, is the only address that may `setIssuer`, `revokeIssuer` and `closePool`, and signs capabilities.
- **`issuer`, a delegated capability authority.** Named by the owner. Signs capabilities for the pool and nothing else, until `issuerValidUntil[poolId][issuer]`.
- **`signer`, a delegated voucher authority.** Authorized by a capability, up to `cap` until `expiry`. One capability spends at every node. The owner can sign vouchers itself, as a node does on its upstream pulls.
- **`provider`, a delivering node.** The payee named in the voucher, the only address that can redeem it, and the recipient of the operator share.

| Group | Function | Purpose |
| --- | --- | --- |
| Nonce | `ownerPoolNonce(owner) → uint256` | Per-owner counter used in `poolId` derivation. |
| Lifecycle | `openPool(deposit) → poolId` | Open a pool and escrow `deposit`, whose credited amount must meet `minDeposit`. Emits `PoolOpened`. |
| Lifecycle | `topUp(poolId, additionalDeposit)` | Add funds to an `Open` pool. Any caller. Emits `PoolToppedUp`. |
| Issuers | `setIssuer(poolId, issuer)` | Owner-only. Make `issuer` active (`issuerValidUntil = type(uint64).max`). Also re-activates a revoked issuer. Emits `IssuerSet`. |
| Issuers | `revokeIssuer(poolId, issuer)` | Owner-only. Set an active issuer's `issuerValidUntil` to `block.timestamp + disputeWindow`. Reverts `IssuerNotActive` otherwise. Emits `IssuerRevoked`. |
| Lifecycle | `redeemMany(batches[])` | The sole redemption entry point ([Redemption and Close](#redemption-and-close)). Returns the total paid. |
| Lifecycle | `sweep()` | Permissionless. Sends the whole fee total in one CCTP transfer. Reverts `BelowMinSweep` while the total is below `MIN_SWEEP` ([FeeRouter Integration](#feerouter-integration)). |
| Lifecycle | `closePool(poolId)` | Owner-only. Start the grace window. Emits `PoolCloseInitiated`. |
| Lifecycle | `reclaim(poolId)` | Any caller, after the grace window. Refund `deposit − totalRedeemed` to the owner. Emits `PoolReclaimed`. |
| View | `getPool(poolId)`, `getAuthorization(poolId, signer)`, `getWatermark(poolId, signer, provider)` and their batch forms | Read pool, signer and lane state. [ADR 016 § Off-Chain Read API](016-contract-interactions.md#off-chain-read-api-client--node-bootstrap) lists the batch reads. |
| View | `issuerValidUntil(poolId, issuer)`, `isIssuer(poolId, issuer)`, `getIssuers(poolIds[], issuers[])` | Issuer state: `type(uint64).max` while active, `0` if never set. |
| View | `unsweptFees()`, `MIN_SWEEP()`, `minDeposit()` | The unswept protocol share of all operators, the immutable minimum for one sweep, and the immutable minimum deposit. |

`PaymentPool` has no governance, no roles and no setter. Every state-mutating function that makes an external call is `nonReentrant` and follows checks-effects-interactions. `pause()` by the immutable `pauser` blocks `openPool` and `topUp` only, and expires after 365 days ([ADR 016 § Access Control Matrix](016-contract-interactions.md#access-control-matrix)).

A node tracks the paid side of each lane from the `PoolRedeemed` events in the receipts of its own `redeemMany` transactions, and reads `getWatermarks` before it submits a batch to catch a receipt it missed. It also reads `getWatermarks` before it registers a [lane with no record](#a-lane-with-no-record). It reads no event log. An owner recovers its pools after a restart from its own `ownerPoolNonce`. A node reconstructs its lanes from its own persisted store, because a pool names no provider.

#### Initial deployment values

The constructor takes `(usdc, tokenMessenger, sweepRecipient, sweepDomain, disputeWindow, operatorBps, minDeposit, minSweep, pauser)`, every one immutable. It rejects a zero address among `(usdc, tokenMessenger, sweepRecipient, pauser)`, an `operatorBps` above 10000 and a zero `minSweep`. `sweepRecipient` is the governance-chain `FeeRouter` and `sweepDomain` its CCTP domain ([ADR 016 § Bridge variants](016-contract-interactions.md#bridge-variants)).

Reference deployment values: `disputeWindow` is **172800 seconds (48 hours)**, `operatorBps` is **9000** (90%), `minDeposit` is **0**, and `MIN_SWEEP` is **25000000** (25 USDC). A testnet deployment can set a lower `MIN_SWEEP`. Governance cannot change any of them.

**Rate bound.** The wire constant `MAX_RATE_PER_MB` = 1000 base units per MB (~$1/GB; [ADR 005](005-protocol.md#adr-005-wire-protocol)) is the upper bound honest requesters reject above. The expected market rate is 10 USDC base units per MB ($0.01/GB).

#### L2 sequencer censorship

An owner, or a colluding sequencer or validator group, calls `closePool` and censors a node's redemptions for the whole grace window, then reclaims. The censorship window of a payment chain is the longest time any party can keep a transaction off the chain: on a rollup, the forced-inclusion delay through the parent chain; on a layer 1, the validator set's power to hold a transaction back.

**`disputeWindow` MUST exceed the payment chain's censorship window.** This is an admission rule for a payment chain ([Appendix: Governance Chain and Payment Chain Admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission)). The reference 48 hours leaves at least 24 hours of effective redemption time on a chain with a censorship window of 24 hours or less. There is no on-chain forced-inclusion detection: the window itself carries the guarantee. A node also keeps a margin below the capability `expiry` ([Revocation](#revocation)).

#### Events

| Event | Emitted by | Indexed | Non-indexed fields |
| --- | --- | --- | --- |
| `PoolOpened` | `openPool` | `poolId`, `owner` | `deposit` |
| `PoolToppedUp` | `topUp` | `poolId` | `additionalDeposit, newDeposit` |
| `PoolRedeemed` | `redeemMany` | `poolId`, `provider` | `lanes[]`: one `uint256` per lane the group paid, the `signer` in the high 160 bits and the lane's new paid cumulative in the low 96 |
| `ClaimsRejected` | `redeemMany` | `provider` | `items[]`: one `{poolId, index, reason}` per rejected entry; `index` is zero for `PoolClosed` |
| `PoolCloseInitiated` | `closePool` | `poolId`, `owner` | `disputeDeadline` |
| `PoolReclaimed` | `reclaim` | `poolId`, `owner` | `ownerRefund` |
| `SweepSent` | `sweep` | | `amount` (the whole fee total), `maxFee` |

`signer` rides in the `lanes` array rather than a topic, so one event carries a whole group. An operator filters `PoolRedeemed` on its `provider` address to list every lane it is paid on.

### Pool price and bytes

The pool enforces no price floor and reads no byte count. It settles each voucher's cumulative `amount` in full. The node protects its own revenue by checking that each proof pays its quoted rate ([Credit Window](#credit-window)).

**The payer and the node agree on money only.** No voucher, bundle or lane record holds a cumulative byte count. A voucher states only the bytes that it assigns to its own stream (`stream_bytes`). A payer that states too many gets `Underpaid`, and one that states too few pays more than the quoted rate, so a false count costs only the payer. Each side can keep its own byte statistics, and no payment decision reads them.

**A voucher can raise `amount` and assign no bytes.** The node accepts the money as unclaimed, and a later proof can claim it. A payer that resumes a lane at what the chain paid opens it this way: its first voucher states the paid amount and assigns no bytes, and a node that holds no voucher of the lane takes it as the anchor.

### FeeRouter Integration

The pool and the governance-chain `FeeRouter` meet through a sweep. The pool pays the operator its share on the payment chain. `FeeRouter` receives the protocol share on the governance chain, and its `forward()` pays all of it to the fee recipient. The split lives in [ADR 026 § Fee split](026-tokenomics.md#fee-split). The `IFeeRouter` interface is canonical in [ADR 016 § Contract: FeeRouter](016-contract-interactions.md#contract-feerouter).

**The sweep.** `sweep()` is permissionless. It sends the whole fee total, and it reverts while the total is below `MIN_SWEEP`. It resets the total before the external call. It calls CCTP V2 `depositForBurn` once, with standard finality, with `mintRecipient` set to `sweepRecipient`, and with a zero `destinationCaller`, so any account can receive the message. It sets `maxFee` to the messenger's `getMinFeeAmount(total)` at call time, or 0 when the messenger does not expose it. The pool reads the fee at each sweep, so an immutable pool keeps sweeping if Circle adds a fee. A sweep earns no vote weight, so any party can send it.

The fee accumulates on the payment chain between sweeps. The fee recipient can wait for cheap gas on the governance chain before it sweeps, receives and forwards. Any other account can make each call earlier, and pays the gas of that call. Operators earn nothing from a sweep. [ADR 016 § Bridge variants](016-contract-interactions.md#bridge-variants) lists the accepted limits of this path.

**Redemption-path invariants.**

1. **Atomic operator payout.** The `operatorBps` share MUST land in the operator's wallet in the same transaction as each redemption, with no claim step, keeper or queue ([ADR 026 § Operator economics](026-tokenomics.md#operator-economics)). Governance cannot lower it.
2. **No reentry.** `redeemMany` and `sweep` hold a `nonReentrant` guard.
3. **Accrued deltas partition each lane's cumulative.** Each redemption accrues a distinct delta, so each USDC unit is counted once.
4. **A sweep never pauses.** `redeemMany` and `sweep` stay live when the pool is paused.

#### Node-to-node redemptions

**Node-to-node cache-miss paid pulls use the same redemption path as client-to-node redemptions.** There is no node-aware branch: the operator share is paid at once and the protocol share accrues, so a self-paid pool pays the protocol share on every cycle. Node-to-node bytes give no vote weight. A pool is node-to-node when both its `owner` and the redeeming `provider` are registered operators. That test is a governance-chain read that nodes use only as admission policy ([Admission and Priority](#admission-and-priority)). The payment chain never reads it.

### EIP-712 Voucher Signature

Capability and voucher signatures use [EIP-712](https://eips.ethereum.org/EIPS/eip-712) typed structured data. The domain is OpenZeppelin `EIP712("PaymentPool", "1")` over the payment chain id and the pool address, so a signature made for one chain or one `PaymentPool` deployment does not replay against another. A node signs vouchers under the payment-chain domain and `operator_sig` under the `OperatorRegistry` domain ([ADR 005 § Signer binding](005-protocol.md#signer-binding)).

**Capability type** (signed by the owner or an issuer):

```solidity
bytes32 constant CAPABILITY_TYPEHASH = keccak256(
    "Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)"
);
```

**Voucher type** (signer-signed, node-addressed):

```solidity
bytes32 constant VOUCHER_TYPEHASH = keccak256(
    "Voucher(bytes32 poolId,address provider,uint256 amount,bytes32 chainRoot,uint256 chunkPrice)"
);
```

`provider` and `chainRoot` are signed but not sent: the contract rebuilds the hash with `msg.sender` and with the root that the preimage hashes to. `chain_length` and `chunk_bytes` are protocol constants and are not signed.

**Verification.** The capability is verified by ECDSA only: `ECDSA.tryRecover(digest, r, vs)` over the EIP-2098 compact pair, which rejects a high-`s` signature. The recovered key must be `pool.owner` or an issuer with `block.timestamp <= issuerValidUntil[poolId][key]`. There is no ERC-1271 path, so a capability stays valid after nodes serve against it, and a node verifies it by recovery plus one cached `getIssuers` read. A key that is neither the owner nor a key the owner ever named is rejected `InvalidCapabilitySignature`. A revoked issuer past its deadline registers nothing and is not reported, so a node that misses the deadline loses only that lane. A node accepts a new capability from an issuer only while the issuer is active.

#### Capability token (`dcap1:`)

A capability travels from the key that signs it to its client as one text token. Any language with an EIP-712 signer can write one. The token is the six characters `dcap1:`, then the base64url form (RFC 4648 § 5, no padding) of exactly 133 bytes. That form is always 178 characters, so a token is always 184.

| Offset | Bytes | Field | Contents |
| --- | --- | --- | --- |
| 0 | 32 | `poolId` | the pool that the capability draws from |
| 32 | 20 | `signer` | the address that the capability authorizes |
| 52 | 8 | `spendingCap` | `uint64`, big-endian, in USDC base units |
| 60 | 8 | `expiry` | `uint64`, big-endian, in Unix seconds |
| 68 | 65 | signature | `r` (32), `s` (32) and `v` (1) of the owner or the issuer over the capability type |

**A signed capability has one token.** A writer sets `v` to 27 or 28. It replaces a high `s` with `n − s` and flips `v`, where `n` is the secp256k1 group order. A reader refuses a token with any of these faults:

- The prefix is not `dcap1:`.
- The body has padding, white space, a character outside base64url, or non-zero unused bits in its last character.
- The body does not decode to 133 bytes.
- `v` is not 27 or 28, or `s` is high.

A valid token is not a valid capability. The token does not name its chain or its `PaymentPool`, so the reader recovers the signing key under the domain of the pool that it expects.

**The prefix is the version.** A different layout or signature scheme takes a different prefix, so an old reader refuses the token and never misreads it.

**Test vectors.** Both vectors use the private key `0x2222…22` (32 bytes of `0x22`), whose address is `0x1563915e194D8CfBA1943570603F7606A3115508`. The domain has chain id `421614` and verifying contract `0x0000000000000000000000000000000000001234`. The terms are:

- `poolId`: `0x11223344556677889900aabbccddeeff00112233445566778899aabbccddeeff`
- `signer`: `0x00000000000000000000000000000000000000a1`
- `spendingCap`: `10000000`

Vector 1 has `expiry` `1900000000`, and its signature has `v` = 27:

```text
digest     0xbf282eeb39df6de4a401d1e0d6d7fce7f3b3c75e26d510b7811c68a2357d8af2
signature  0x61b59bacc92e68dfe92f56fcbfaf6c4cf6ca5235b2bf6a6e36e1a4ee7029ecaf1554d639772c8c23560656e22d11aa0c37bdef7cf269b61d93ebee1958015b0d1b
token      dcap1:ESIzRFVmd4iZAKq7zN3u_wARIjNEVWZ3iJmqu8zd7v8AAAAAAAAAAAAAAAAAAAAAAAAAoQAAAAAAmJaAAAAAAHE_swBhtZusyS5o3-kvVvy_r2xM9spSNbK_am424aTucCnsrxVU1jl3LIwjVgZW4i0Rqgw3ve988mm2HZPr7hlYAVsNGw
```

Vector 2 has `expiry` `1900000001`, and its signature has `v` = 28:

```text
digest     0xf57344a39c94884c08b91fda57db455406b9a8d6520c32f019ef9556c4b341be
signature  0x1198e313cef1b4f8c8772d7dc77c6efe20fb8e38fdbbb30d92bb8b478e6803bf5af0098949e7547d9ccc1c3e44159db34c80ec4de0c53fa5aa77d10795e85f551c
token      dcap1:ESIzRFVmd4iZAKq7zN3u_wARIjNEVWZ3iJmqu8zd7v8AAAAAAAAAAAAAAAAAAAAAAAAAoQAAAAAAmJaAAAAAAHE_swERmOMTzvG0-Mh3LX3HfG7-IPuOOP27sw2Su4tHjmgDv1rwCYlJ51R9nMwcPkQVnbNMgOxN4MU_pap30QeV6F9VHA
```

#### Voucher signatures are compact, and their signers are EOAs

The signer of a voucher is the key that `ECDSA.tryRecover(digest, r, vs)` gives over the [EIP-2098](https://eips.ethereum.org/EIPS/eip-2098) compact pair. A high-`s` signature is rejected. The lane entry is a static ABI struct of 4 words (128 bytes):

| # | Field | Type | Contents |
| --- | --- | --- | --- |
| 1 | `claim` | `uint256` | packed: `chainIndex = uint8(claim)`, `chunkPrice = uint64(claim >> 8)`, `amount = claim >> 72` |
| 2 | `r` | `bytes32` | EIP-2098 compact signature, first word |
| 3 | `vs` | `bytes32` | EIP-2098 compact signature, second word |
| 4 | `preimage` | `bytes32` | the released value being redeemed: the root itself at index 0, and `0` on a sealed voucher |

A capability registration is a static struct of 3 words (96 bytes): `terms`, which packs `expiry = uint64(terms)` and `spendingCap = terms >> 64`, then `r` and `vs`.

**The entry carries nothing that the contract can derive.** The signature gives the signer, the preimage gives the chain root, and `msg.sender` is the payee. **Packing changes no signature:** the contract unpacks each field to its EIP-712 type before it rebuilds the struct hash. It reads every bit above `chunkPrice` as the amount, so a set bit that the signer did not sign breaks the signature. On a sealed voucher the preimage and most of `claim` are zero, so a cooperative redemption compresses well on an L2.

The cost is that a voucher signer must be an EOA. A lane is free to open while a pool is not, so an adversary funds one pool and spreads dust across many lanes, and the per-lane cost of a batch sets the floor on the balance a node can afford to collect. A genuine publisher with millions of client lanes has the same shape, so only a cheaper lane helps both. A pool owner is unaffected: a Safe owns a pool and delegates to EOA issuers and signers ([ADR 024](024-account-abstraction.md#adr-024-account-abstraction-and-safe-smart-wallet-support)).

### Voucher ordering

Vouchers carry **no nonce**. A voucher is ordered and replay-checked by its cumulative `amount`. The node expects the next voucher to advance the lane's accepted cumulative by the rate times the newly delivered bytes: `expected = last_amount + chunk_price × ⌈new_bytes / CHUNK_BYTES⌉`. Preimages order on the other axis, by chain index ([Concurrent Streams](#concurrent-streams)). The two axes meet at redemption, where `claimed = amount + chain_index × chunk_price`. A voucher at or below the accepted cumulative is **already satisfied** and advances nothing, but the lane must still hold the price of the bytes it assigns, or the node rejects it `AmountRegression` with the watermark bundle. A payer whose ledger trails the node can sign such a voucher for its next blob. On-chain redemption is cumulative, so a stale claim pays 0 and a voucher re-presented after a top-up collects only the unpaid remainder.

## OperatorRegistry and NodeId Claims

The node registry, each operator address's NodeId claim, and the TOKEN deposit live in `OperatorRegistry` on the governance chain. The payment chain never reads them. [ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry) holds the surface and the claim rules.

### Off-Chain (Ephemeral) Binding for Clients

A client without on-chain registration MAY include a signed binding in its `StreamRequest`. It attests a NodeId-to-Ethereum-address mapping for the connection's lifetime. The node verifies the signature by recovering the signer from the fixed 65-byte form and comparing it against the claimed address. A smart-account binding is rejected fail-closed, so a client binds and signs with an EOA, and a Safe funder is served through a capability-delegated EOA `signer` ([ADR 024 § Off-Chain Signature Verification — EOA Recovery Only](024-account-abstraction.md#off-chain-signature-verification--eoa-recovery-only)). The verified address is a gate, not an attribution source: the node refuses a request whose voucher `signer` is not the bound address, before any bytes are delivered. The binding is not stored on-chain. Wire details are in [ADR 005](005-protocol.md#client-identity-binding).

#### Binding Message Format

The binding is EIP-712 typed data `BindNodeId(bytes32 nodeId)`, signed by the Ethereum key, where `nodeId` is the 32-byte ed25519 iroh `NodeId`. It carries no nonce: the node applies it only to the authenticated connection whose remote id is `nodeId` ([ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)). The domain names the `OperatorRegistry` deployment (name `"OperatorRegistry"`, version `"1"`, chain id, contract address). It is an off-chain namespace: no contract verifies this signature.

## Admission and Priority

Node admission and queueing policy is implementation-defined and lives outside the protocol. The wire carries no priority bits, and the pool and voucher mechanisms encode no per-stream priority state. Congestion is expressed through `NotFound`, the refusal class for "cannot serve now" ([ADR 005 § Open-time refusal classes](005-protocol.md#open-time-refusal-classes)). Every stream answers before admission, and the node sheds load at the first voucher with a `StreamError` before any chunk ([ADR 005 § Admission](005-protocol.md#admission)), so an unpaid discovery open takes no shed slot. A node that is loaded, or that has a low disk, can also end a stalled stream later, with `NotFound` or a `RATE_LIMITED` reset ([ADR 005 § Stalled streams](005-protocol.md#stalled-streams)). An admitted stream counts against the per-client cap of its client, and against the node-wide limit from its first credit ([ADR 005 § Unpaid streams](005-protocol.md#unpaid-streams)).

**Participation** is one admission signal. `OperatorRegistry.isActive(address)` is readable on-chain for requesters that are themselves registered operators, in practice node-to-node cache-miss pulls. Nodes MAY prioritize admission for participating operators, and MAY read `participatingSince` and `nodeIdBoundEpoch` for that policy ([ADR 042 § NodeId bind epoch](042-participation-and-capacity-burn.md#nodeid-bind-epoch)). End clients are not registered, so their lane eligibility comes from reputation, region, or an allow-list.

## Participation and Pool Interactions

Participation and the pools are independent by design. The operator deposit is TOKEN in `OperatorRegistry` on the governance chain. Pool funds are owner deposits in `PaymentPool` on a payment chain. `PaymentPool` never holds or moves TOKEN and never reads `OperatorRegistry`, so payment is never gated by participation ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)).

**Exit does not block redemption.** A deregistered or lapsed node keeps the revenue it earned. Its outstanding vouchers redeem normally, because `redeemMany` checks pool and register state, not registry status. A node that does not participate is outside the DHT, so requesters that discover nodes there do not find it, but a requester that reaches it directly can still pay it.
