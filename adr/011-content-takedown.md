# ADR 011: Content Takedown and Origin Assignment

**Status:** Accepted

## Context

deCDN is delivery infrastructure optimised for regional performance. It is not a censorship-resistant storage network. Node operators are businesses with real legal obligations: DMCA safe harbour (US), DSA hosting provider duties (EU), and national laws on illegal content. These laws require a working takedown mechanism. Without one, every operator runs uninsured legal exposure.

Origin assignment is the related problem: which operators may act as origins for which content. A seated origin attests the content it serves, and every cache serves a hash only under a live attestation ([ADR 005 § Serving rule](005-protocol.md#serving-rule)). So the origin seat set is also the network-wide removal path. Origin assignment builds on the publisher and namespace primitive of [ADR 002](002-content-addressing.md#publisher-identity-and-namespaces).

This ADR specifies:

1. Global removal: the publisher withdraws its content through origin attestations, and the emergency authority and the foundation back it up.
2. Regional notice lists: per-jurisdiction lists of one-way tags that the nodes of that jurisdiction follow.
3. The local denylist: operator-initiated removal on one node.
4. The positive authority for origin assignment (`OriginAssignment`) with a swappable vetting policy.

## Decision

Content takedown has three layers. Each layer acts on its own.

- **Global removal is a publisher action.** A node serves a hash only while it holds a live origin attestation for it ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). A publisher withdraws a hash from the whole network when its seated origins stop attesting it, or when it unseats its origins. The emergency authority backs this with `OriginAssignment.suspendNamespace` ([§ Namespace suspension](#namespace-suspension)). Governance backs it with `removeOrigin` and with un-vetting through the installed policy.
- **Regional removal uses notice lists.** `ContentBlacklist` holds one list per region. Each list holds one-way tags of content hashes. Only the body that the foundation registers for a region writes that region's list. A node follows the list of its own region and of any extra regions its operator configures ([§ Regional notice lists](#regional-notice-lists)).
- **Local removal uses the denylist.** Each operator refuses hashes on its own node through `[content] denied_hashes`, with no chain action ([§ Local Denylist](#local-denylist)).

`OriginAssignment` is the positive authority over origins. A swappable vetting policy decides which publisher wallets may seat origins. A vetted publisher then picks its own origins from the registered operator set ([§ Origin Assignment Authority](#origin-assignment-authority)). An origin registers in `OperatorRegistry` with no deposit ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)).

## Regional notice lists

### Why one-way tags

A publisher's attestation withdraws a hash everywhere or nowhere. Content that is legal in most jurisdictions and banned in one needs a list that only the nodes of that one jurisdiction follow. Regional lists exist for that case.

Each list entry is a one-way tag of the hash, never the hash. The BLAKE3 hash is the fetch key. A list of hashes is a directory of illegal content, and each add transaction opens a fetch window for that content. A tag lets a node test a hash it already has. A tag tells a reader nothing unless the reader already knows the hash.

The list informs honest operators. It does not punish. An operator who ignores its region's list answers to that region's law. Takedown acts on content. No contract call removes a specific operator from the network.

### Tag derivation

```
tag = blake3::derive_key("decdn deny-tag v1", H)
```

`H` is the 32-byte BLAKE3 content hash. The node computes the tag of each hash it looks up and tests it against its local tag set. A regional body computes the tag from the hash in the notice it acts on, so it never fetches the content.

### Region key

A region key is the canonical region code, an ISO 3166-1 alpha-2 code, left-aligned and zero-padded in `bytes32`, the same packing as Solidity's `bytes32("DE")`. `bytes32(0)` is never a valid region. The contract stores `bytes32` keys at every layer, so the value a body writes is byte-identical to the value a node reads.

### Contract: ContentBlacklist

The Solidity sources in `contracts/src` are canonical for every signature, event and revert in this ADR. The table gives each function's role.

| Function | Caller | Effect |
|----------|--------|--------|
| `addTag(region, tag, noticeDigest)` | The body registered for `region` | Lists the tag. A re-add of a listed tag emits `TagAdded` with the new digest and appends no ledger record. |
| `removeTag(region, tag)` | The body registered for `region` | Removes the tag. Reverts on an absent tag. |
| `registerRegionalBody(region, body)`, `deregisterRegionalBody(region)` | `FOUNDATION_ROLE` | Binds or unbinds the one body of a region ([§ Regional bodies](#regional-bodies)). |
| `tagCount(region)`, `tags(region, offset, limit)`, `isTagged`, `regionalBodyOf`, `regionOfBody` | Anyone | Views. Order is not stable across mutations, so a reader pages at one pinned block. |
| `mutationCount()`, `getMutations(from, limit)` | Anyone | The mutation ledger ([§ Following the mutation ledger](#following-the-mutation-ledger)). |

The contract holds no funds, makes no external calls, and has no pause and no emergency role. Its events serve indexers and audit. A node does not read them.

`noticeDigest` is the body's non-zero digest of the notice it acts on. It binds the entry to a notice document for audit and says nothing about the content. The document stays off-chain.

### Regional bodies

A regional body is an address, for example a multisig or a governance contract. The foundation registers it for one region with `registerRegionalBody(region, body)`. The foundation acts directly, with no vote and no timelock delay ([ADR 009 § Foundation](009-governance.md#foundation)). Registration binds the body to exactly one region, and that binding is the authority: `addTag` and `removeTag` require the caller to be the body registered for the region in the call. The rule holds in both directions. A region has at most one body, and a body writes at most one region.

`deregisterRegionalBody(region)` unbinds the body. The region's tags stay listed. The next body that the foundation registers for the region inherits them and can edit them.

**At launch:** no regional bodies are registered, and every list is empty. The contract surface supports regional bodies from the start, so the foundation adds them with no redeploy. A body is expected to be a multisig whose signers have legal presence in its jurisdiction.

### Removing a wrongful entry

The body that listed a tag removes it with `removeTag`. The removal appends a `TAG_REMOVE` record, and each node drops the tag at its next poll. The foundation reaches a regional entry only through the body: it deregisters the body and registers a new one, which then removes the tag. No separate dispute process sits on top of the lists.

## Hash evasion

A tag matches one exact hash. A one-byte change produces a new BLAKE3 hash and a new tag, so a re-encoded copy needs its own notice. Every hash-based moderation system shares this limit.

The publisher path does not depend on the hash. A namespace suspension, an unseated origin or an un-vetted publisher removes every hash that the namespace's origins attest, re-encoded copies included. A cache serves only content that a seated origin attests ([ADR 005 § Serving rule](005-protocol.md#serving-rule)), so content that no vetted publisher attests does not spread on honest nodes.

**Perceptual hashing is out of scope for the protocol.** Perceptual hash algorithms (PhotoDNA and PDQ for images, TMK for video) detect near-duplicate content. They are specific to a content type, and deCDN is content-agnostic. Perceptual hash checking against industry hash databases (the NCMEC hash-sharing program, StopNCII) is an operator obligation off-chain. Each operator accepts that duty at registration under [ADR 019 § Operator Safety Obligations](019-node-onboarding.md#operator-safety-obligations), which records operator assent on-chain with no content primitive here.

## Origin Assignment Authority

This section specifies the positive authority over origins: which operators may act as origin backers for which content.

### Why positive authority is part of governance

Without positive authority, origin assignment is purely off-protocol. Content owners configure backends on their own, and the network has no on-chain record of "this operator serves namespace X". Any registered operator could then claim to be an origin, and no party could withhold the origin role. Positive authority gives the DAO a tool to grant and withhold the origin role. Because every cache serves only attested content, the same seat set is also the network-wide removal path.

The publisher and namespace primitives are defined in [ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces). Recap:

- A **publisher** is an Ethereum address that owns at least one namespace in `PublisherRegistry`. The first successful `createNamespace()` call makes an address a publisher, with no separate registration step.
- A **namespace** is a publisher-owned `uint256` identifier for a content set and the unit of origin addressing. A request names the namespace its content is published under.
- **Namespace 0** (`namespaceId == 0`) has no publisher and no authorized origins. On a request it means only that the requester does not name the namespace ([ADR 002 § Namespace 0](002-content-addressing.md#namespace-0)). Origin assignment applies only to registered namespaces.

### Two planes: vetting and seating

Origin authorization answers two different questions, and each one gets its own plane:

1. **May this wallet seat origins at all?** A swappable **vetting policy** decides this. `OriginAssignment` holds one foundation-settable `IVettingPolicy` address and asks it `isVetted(publisher)`. It depends on nothing more. How a wallet becomes vetted (a manual approval, a timelocked governance grant, an on-chain attestation, or no gate) lives entirely inside the installed policy.
2. **Does this publisher want operator B serving its namespace?** This is the publisher's own question. The publisher asks it constantly. Each answer is a single-operator delta. Each delta takes effect in the transaction that carries it.

The **cold plane** is publisher vetting, delegated to the policy. `addOrigin` seats an origin only when `vettingPolicy.isVetted(msg.sender)` is true. A concrete policy is always installed, never the zero address, so the check is unconditional and fails closed. "Deny everyone" is a policy whose `isVetted` returns false. Governance changes the vetting procedure by installing a different policy with `setVettingPolicy`, never by changing `OriginAssignment`.

The **hot plane** is origin seating. A vetted publisher calls `addOrigin(namespaceId, operator)` for a namespace it owns. The contract validates that operator alone (registered in `OperatorRegistry`, not already seated, within `MAX_ORIGINS_PER_NAMESPACE`) and seats it immediately. `removeOrigin` unseats one operator the same way. Validation covers only the operator being added, so a transient failure on a live origin never blocks the seating of a redundant one.

This split preserves one guarantee. The network, through the policy that the foundation installs, decides who may seat origins. The publisher only chooses among registered operators, and only for its own namespaces. Seating checks registration only, because an origin registers with no deposit and participation is optional for it ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)).

### The vetting seam

The whole dependency between `OriginAssignment` and any policy is one view function, `IVettingPolicy.isVetted(publisher)`: true when the publisher may seat origins now. A policy is free to add its own surface, for example a publisher-initiated on-chain application, a timelocked notice window or an attestation read. None of it is part of the seam, and `OriginAssignment` does not depend on it.

### Vetting policies

The foundation installs one policy at genesis and swaps it at any time with `setVettingPolicy`. Each is a small contract behind the seam above:

- **ManualVettingPolicy**: the genesis default. A `VETTER_ROLE` holder approves publishers. `VETTER_ROLE`'s admin is `FOUNDATION_ROLE`, so the foundation decides who vets (an operator wallet, the signing key of a publisher sign-up service, a multisig, a Safe, or the Timelock, which calls `setVetted` through an ordinary DAO proposal) and moves that authority by reassigning the role, with no contract swap. The role confers only vetting, and the foundation revokes or re-points it at any time, so it is not a standing back door. A vetter approves a publisher in one of two ways:
  - **Signed approval.** The vetter signs an EIP-712 `Vetting(publisher, nonce)` message off-chain and gives it to the publisher. The publisher submits it with `claimVetting(publisher, signature)` and pays the gas. The contract accepts the signature only if its signer holds `VETTER_ROLE` when the claim lands and `nonce` equals the publisher's current `nonces` value. Only an EOA vetter can sign. A signature has no expiry. While the signer does not hold `VETTER_ROLE`, its unclaimed signatures fail. A new grant of the role to the same key makes them valid again. To void them permanently, governance rotates the role to a new key.
  - **Direct call.** The vetter calls `setVetted(publisher, bool)` and pays the gas. This is also the only way to un-vet. An un-vet increments the publisher's nonce, so a signature issued before the un-vet cannot vet the publisher again.

  How a vetter decides to approve (an email sign-up, an identity check, a governance proposal) stays off-chain. The contract records only that a vetter approved the wallet. A change of procedure needs no contract change. A policy swap voids all unclaimed signatures, because each policy is its own EIP-712 domain.
- **OpenVettingPolicy**: vets every publisher. For local and test deployments only. It is never installed on a production network.
- Future policies fit the same seam without a change to `OriginAssignment`, for example a policy with a publisher-initiated on-chain application and an enforced notice window. Each is a foundation `setVettingPolicy` call.

### Contract: OriginAssignment

| Function | Caller | Effect |
|----------|--------|--------|
| `setVettingPolicy(policy)` | `FOUNDATION_ROLE` | Installs a vetting policy. Rejects the zero address, so a policy is always present and `addOrigin` fails closed. |
| `addOrigin(namespaceId, operator)` | Vetted namespace owner | Seats one origin at once. Validates only the operator it adds: registered, not already seated, within `MAX_ORIGINS_PER_NAMESPACE` (a constant of 10, which bounds the seat lists that nodes read). Also removes each seated address whose `migratedTo` chain ends at the operator. The removal comes before the cap check. Thus one operator never holds two seats. A later `removeOrigin` of the operator is final: no prune seats it again. The gas of the call grows with the length of each seated chain. |
| `removeOrigin(namespaceId, operator)` | Namespace owner, or `FOUNDATION_ROLE` | Unseats one origin. It follows the operator's `migratedTo` chain to the address that holds the seat. Thus a migration and a prune before the call do not save the seat. Reverts when no address on the chain holds a seat. An empty set leaves the namespace unassigned. |
| `pruneInactiveOrigin(namespaceId, operator)` | Anyone | Reverts while the operator is registered. Moves the seat to the registered end of the operator's `migratedTo` chain when that address is not seated, else removes the seat. |
| `suspendNamespace(namespaceId, noticeDigest)` | `EMERGENCY_ROLE` | Suspends the namespace for one term, once per namespace ([§ Namespace suspension](#namespace-suspension)). |
| `liftSuspension(namespaceId)` | `FOUNDATION_ROLE` or `EMERGENCY_ROLE` | Ends a live suspension. The one use stays spent. |
| `getOrigins`, `isAuthorizedOrigin` | Anyone | The seated set. Empty or false for namespace 0 and while the namespace is suspended. |
| `assignedNamespaceCount`, `assignedOrigins(offset, limit)` | Anyone | Enumerates the namespaces with seats, each with its `getOrigins` answer, so a directory needs no event replay and no call for each namespace. A reader pages at one pinned block. |
| `isVettedPublisher(publisher)` | Anyone | Passthrough to the installed policy. |

An off-chain consumer treats each seat event as a signal to re-read `getOrigins(namespaceId)`, not as a delta to apply ([ADR 022 § FIND_VALUE Flow](022-content-discovery.md#find_value-flow-cache-miss--dht-lookup)). The vetting lifecycle emits from the installed policy.

### Edge cases

- **Swapping the policy or un-vetting a publisher** affects future seating only. Seated origins stay, and the foundation removes them one at a time. Eviction from every namespace in one call is unbounded in the publisher's namespace count.
- **A namespace transferred to an unvetted owner** keeps its seated origins. The new owner can remove origins but not add them until the policy vets it.
- **A reverting or misconfigured policy** makes `addOrigin` revert. A loud failure is preferable to silently denying every publisher.
- **A seated origin that leaves the registry** needs no reaction from `OriginAssignment`. Consumers drop an unregistered operator, and a prune clears the entry.
- **A seated origin that migrates** ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)) keeps its seat on the old address until a prune moves it, so the namespace keeps its origin with no publisher action. An `addOrigin` of the new address also removes the old seat. Only a `migrate` that the operator sends and the new address signs sets the target, so a prune caller cannot choose it. The move swaps one seat for another, so it succeeds at the cap. A `removeOrigin` of the old address follows the chain and unseats the address that holds the seat. Thus a repeated `removeOrigin` of the old address also unseats a successor that the publisher seats again later.

### Lifecycle

1. **Publisher vetting.** The publisher becomes vetted through the installed policy. Under the genesis `ManualVettingPolicy` a `VETTER_ROLE` holder approves the wallet off-chain. The holder either gives the publisher a signed `Vetting` approval, which the publisher submits with `claimVetting` (`decdn publish vet`), or calls `setVetted(publisher, true)` itself. Once the approval lands, the publisher can seat origins immediately. Vetting is per wallet and covers every namespace the publisher owns, now and later.
2. **Origin seating.** The vetted publisher calls `addOrigin(namespaceId, operator)` for each operator it wants. The contract validates ownership of the namespace, the publisher's vetted status (via the policy), and that operator's registration, uniqueness and the per-namespace cap. The operator is authorized when the transaction confirms.
3. **Operator notification.** Seated operators are authorized to act as origins for the namespace. They configure their origin store locally and begin serving the namespace's content. The wire protocol does not distinguish origins from cache nodes in a discovery answer. Origin status is a publisher-level commitment that `getOrigins(namespaceId)` surfaces for off-chain consumers.
4. **Removal.** A publisher may unseat an operator from its own namespace at any time, for example when the operator performs poorly. The foundation may unseat any operator from any namespace. The foundation may also un-vet the publisher through the installed policy to stop further seating.

The split between the two decisions is deliberate. Publishers know their content best, so they choose which operators serve it. The network decides whether a publisher may seat origins at all, through a policy the foundation can swap as compliance needs change. Only that second question needs protocol-wide policy.

The backstops are reactive, not preventive. The foundation removes a bad origin or un-vets a bad publisher. The emergency authority suspends a namespace when a removal cannot wait for the foundation (see [§ Namespace suspension](#namespace-suspension)). Each backstop takes effect on its own. Content integrity does not depend on any of them. Clients verify bytes against the BLAKE3 address, whoever served them ([ADR 002](002-content-addressing.md#adr-002-content-addressing)).

### Namespace suspension

A publisher withdraws its own content: it unseats its origins, or its origins stop attesting a hash (see [§ Unassigned namespaces](#unassigned-namespaces)). The foundation unseats any origin. Namespace suspension closes the gap when a publisher does not respond and the content must leave the network at once, before the foundation can act.

- **Who.** Only the `EMERGENCY_ROLE` holder calls `suspendNamespace(namespaceId, noticeDigest)`. The default holder is the emergency multisig. `FOUNDATION_ROLE` administers the role, so the foundation assigns and rotates the holder.
- **Effect.** While a namespace is suspended, its seats do not count. `getOrigins` returns an empty list and `isAuthorizedOrigin` returns false. The seats stay in storage. Each node drops the namespace's seats at its next seat-set read, so every origin attestation under the namespace becomes invalid ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). A cache then stops serving a hash of the namespace, unless it holds a live attestation for the hash in another namespace. Other namespaces of the same publisher do not change.
- **Term.** A suspension lasts `SUSPENSION_TERM`, 14 days. The term is a constant. It leaves the foundation time to act before the suspension lapses. When the term ends, the seats count again with no transaction.
- **One use per namespace.** The emergency authority suspends each namespace one time only. A lapse or a lift does not give it a second use. Thus the emergency authority cannot keep a namespace off the network past one term without a vote.
- **Lift.** The foundation or the emergency authority lifts a live suspension at any time with `liftSuspension`. The emergency authority lifts its own suspension when it was a mistake or when the publisher has already removed the content, so the namespace does not wait for a vote. A lift only reduces the suspension: it leaves the one use spent.
- **Foundation.** To keep a namespace off the network after the term, the foundation unseats its origins with `removeOrigin` and un-vets the publisher through the installed policy, so that the publisher cannot seat new origins.
- **Notice.** Each suspension commits to a notice document through `noticeDigest`, a non-zero `bytes32`. The `NamespaceSuspended` event records it, so each use is publicly attributable to a document. The document itself stays off-chain.
- **Publisher seating during a suspension.** The publisher can still call `addOrigin` and `removeOrigin`. A new seat does not count until the suspension ends.
- **Prune during a suspension.** `pruneInactiveOrigin` works during a suspension. A migrated seat moves in storage and counts when the suspension ends.

### Namespace 0

`namespaceId == 0` has no publisher and no authorized origins. `OriginAssignment` holds no set for it: `getOrigins(0)` is empty and `isAuthorizedOrigin(0, op)` is always false. `addOrigin(0, op)` reverts for every caller, because `ownerOf(0)` is the zero address. Namespace 0 holds no seats, so it attests nothing. A hash becomes discoverable and servable only through an operator that holds an origin seat in a registered namespace, whose live origin attestation every DHT record and every served answer carries ([ADR 002 § Namespace 0](002-content-addressing.md#namespace-0), [ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)).

### Unassigned namespaces

A registered namespace with no seated origin is **unassigned**. No operator is authorized as origin for its content, and no operator signs an origin attestation in it. A cached copy stays servable only while its holder holds a live attestation for the hash in some namespace ([ADR 005 § Serving rule](005-protocol.md#serving-rule)). When a publisher unseats its origins, their attestations in the namespace become invalid at each node's next seat-set read. Each cache then stops serving the hash, unless it holds a live attestation for the hash in another namespace. This is by design: it lets a publisher withdraw a content set from the network by leaving its namespace unassigned or unseating its origins. A publisher that keeps its origins seated and has them stop attesting a hash withdraws that hash within the TTL that they sign ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)).

### Duplicate-address rejection

The contract rejects an `addOrigin` for an operator already seated in the namespace. The authorized set is an `EnumerableSet`, so a repeat add cannot inflate it. The revert turns a silent no-op into an explicit caller error. It also stops a publisher from reading a successful transaction as added redundancy. Operator-set sizing is a publisher and governance policy decision, not a contract invariant. The protocol enforces no redundancy floor.

### Cross-contract integration

- `OriginAssignment` reads `PublisherRegistry.ownerOf(namespaceId)` to validate that the caller owns the namespace it seats or unseats an origin for.
- `OriginAssignment` makes no `PublisherRegistry.namespaceCount` read. Vetting is the installed policy's concern, and `OriginAssignment` only asks it `isVetted(publisher)`. A policy that gates its own application on namespace ownership reads `namespaceCount` itself.
- `OriginAssignment` reads `OperatorRegistry.isRegistered(operator)` to validate an origin candidate at seating time. The check runs at seating only. Consumers filter an operator that deregisters while seated through their own registration check, so a lookup makes no cross-contract call. `pruneInactiveOrigin` reads the same `isRegistered` to clean up an entry once the operator leaves the registry, one (`namespaceId`, operator) pair at a time. It also reads `OperatorRegistry.migratedTo` to move the seat of an operator that migrated. `addOrigin` reads `migratedTo` too, to remove each seat whose chain ends at the operator it seats. The walk has no hop bound, and only the seated operator makes its chain longer. A chain that makes `addOrigin` exceed the block gas limit blocks seating in the namespace until the publisher or the foundation calls `removeOrigin` on that seat. `removeOrigin` reads `migratedTo` too. It walks the chain of the operator it names until it reaches the address that holds the seat. A removal of a seated address reads no chain.
- `OriginAssignment` holds no `ContentBlacklist` binding, and `ContentBlacklist` holds no `OriginAssignment` binding.

### Permissionless property

`OriginAssignment` makes the origin role DAO-gated for registered namespaces, through the publisher-vetting plane. Cache-only serving stays permissionless: any operator may fetch cached blobs from authorized origins and re-serve them, whatever its `OriginAssignment` membership. Serving and discovery follow the origin role: a cached copy is servable and discoverable only while its holder holds a live attestation of a seated origin ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). Namespace 0 has no authorized origins at all. See [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh) for the permissionless-role model.

## Node Behavior

### Followed regions

A node follows the list of each region in this set:

- The canonical region of its own on-chain `regionHint`. The node reads `regionHint` from `OperatorRegistry` at the pinned block of each poll, so a region change takes effect at the next poll ([ADR 001 § Node Region Metadata](001-network.md#node-region-metadata)).
- Each region in `[content] regions` in local config. The list holds ISO 3166-1 alpha-2 codes, and the node applies it at restart. It serves an operator with obligations in more than one jurisdiction.

When `regionHint` is not a valid region code, the node follows only its configured regions. The set is local. It has no contract surface. A list outside the set does not change what the node serves. Regional compliance is the operator's legal obligation for its own node.

Node region is self-reported and unverified at the protocol level ([ADR 001 § Node Region Metadata](001-network.md#node-region-metadata)). A node that declares a false region stays out of its real region's list. The backstop is the operator's legal exposure in its real jurisdiction, not a protocol offense.

### Enumerating the deny-set

The node keeps a local tag set: the tags of every followed list. It reads all chain state by `eth_call` and reads no event logs. This section and [§ Following the mutation ledger](#following-the-mutation-ledger) are the canonical specification of the notice-list sync.

On boot, the node builds the tag set from a snapshot. It pins the governance chain's `safe` block and does all of these reads at that block:

1. It reads `mutationCount` and keeps the value as its ledger cursor.
2. It reads its own `regionHint` from `OperatorRegistry` and computes the followed regions ([§ Followed regions](#followed-regions)).
3. For each followed region, it reads `tagCount(region)` and pages `tags(region, …)`. A page count that does not match `tagCount` aborts the snapshot. The node does not seat a partial set.

The node persists no tag set and no cursor. Each boot builds a new snapshot, so a node that returns after downtime has no gap to recover.

A fail-closed readiness gate keeps every ALPN listener shut until the node enforces its first snapshot. Nodes SHOULD expose the `decdn_blacklist_watcher_last_tick_timestamp_seconds` gauge for operational monitoring. See [Appendix: Observability](appendix-observability.md#appendix-observability-and-metrics).

### Following the mutation ledger

`ContentBlacklist` keeps an append-only mutation ledger. Each state change appends one `Mutation` record: `TAG_ADD`, `TAG_REMOVE`, `BODY_REGISTER` or `BODY_DEREGISTER`, with the block timestamp, the region key and the tag or body address. A call that leaves the state as it was appends nothing. A re-add of a listed tag emits `TagAdded` with the new notice digest and appends no record. Each record carries all that a node needs to apply it, with no other read.

While running, the node polls every `blockchain.content_blacklist_poll_interval_sec`, at most 5 minutes. Each poll pins the governance chain's `safe` block and does all of its reads at that block. A record at or below the `safe` block does not change, so a reorg cannot replace a record that the node applied.

1. The node reads `mutationCount`. If the count is below the cursor, the chain reorganised past the `safe` block. The node then builds a new snapshot as on boot.
2. The node reads its own `regionHint` again and computes the followed regions. It pages the list of a newly followed region as on boot. It drops the tags of a region it no longer follows.
3. If the count is above the cursor, the node reads `getMutations(cursor, …)` in pages up to the count. It applies the records in ledger order and sets the cursor to the count.

The node applies a `TAG_ADD` or `TAG_REMOVE` record only when its region is a followed region. A body record changes no tag, so the node applies it as a no-op. An add and a remove of the same tag between two polls leave the tag count unchanged, but they move the ledger by two records, so the node applies both.

A successful poll stamps the chain-freshness clock, whether or not the count moved.

### Enforcement

The cache holds the live tag set. Every "will this node serve, announce or acquire `H`" check goes through one predicate. Its consumers are the serve path, the DHT republisher, the fill paths and the per-MB in-flight re-check. Each computes `tag(H)` and tests it against the tag set. The node never sends a content hash to its RPC provider: it makes no per-hash `eth_call`.

When the tag set changes, and at boot, the node does these steps in order:

1. **Stop serving and announcing.** It swaps in the new tag set. From that moment the serve path refuses a listed hash with `Declined` ([§ StreamRequest Response](#streamrequest-response)), and the DHT republisher stops publishing records for it ([ADR 022](022-content-discovery.md#adr-022--content-discovery-at-scale)).
2. **Evict.** It scans the hashes it holds and durably evicts every one whose tag is listed ([ADR 040 § Pinning, durable operator-evict, and the open-stream pin stay engine-enforced](040-cache-policy.md#pinning-durable-operator-evict-and-the-open-stream-pin-stay-engine-enforced)).

Eviction is one-way. A later `removeTag` lifts the tag refusal and leaves the eviction in place.

An in-flight stream for a listed hash ends at the next chunk boundary, after the node reveals the preimage for the chunk it already delivered. Termination is a stream reset with no `StreamEnd` sentinel, not an error frame. The QUIC code is `NO_ERROR`, so the client does not score the node as faulty for a takedown ([ADR 005 § Application error codes](005-protocol.md#application-error-codes)). A client that asks for the hash again gets `Declined` from the open-time gate and tries other nodes.

### Serving while chain-stale

Every serve-path guard that enforces on-chain state reads a local projection. The tag set, the pool-solvency check and the per-signer capability cap all advance only while the node's chain reads reach the RPC. During an RPC outage each guard passes on stale state. A tag, a drained pool or a spent capability that lands on-chain during the outage stays invisible to the node. The node keeps signing stream responses it can no longer vouch for, and each signed `StreamResponse{ok:true}` attributes the serve to it.

The node bounds this exposure with a grace window. It records the wall-clock time of the last successful notice-list poll. The lists are governance-chain state, so the clock follows the governance-chain reads. When the node has been unable to reach the chain for longer than `chain_staleness_grace_sec`, the serve path refuses new requests, discovery opens included. The serve refusal is `NotFound`, which is reputation-benign, so a client re-routes to a peer whose chain reads are live. The node can answer differently once its chain reads recover, so the refusal does not remove it from the client's candidates. This is the runtime counterpart of the boot readiness gate: the boot gate keeps every listener shut until the first snapshot is enforced, and the staleness gate stops the same signed surfaces when the chain reads go stale after boot.

The signal is the successful poll tick, not the last ledger record. A quiet chain appends no records for long periods. A clock keyed on records would take a node dark in any quiet period. A successful tick stamps the clock, including a tick where `mutationCount` did not move. The boot snapshot stamps it too, so a node that has just built its tag set is never treated as stale.

The grace window is one operator-local value, always evaluated. It has no separate on/off flag. An operator who accepts the stale-serving risk sets the window large. The default is 30 minutes. This keeps the time an outage can hide a new tag short, while a short RPC blip never takes the node dark. Config resolution rejects a value of `0`, because a zero grace refuses every serve. This gate is distinct from the RPC connectivity watchdog, which only reports reachability to a metric and gates nothing. The window is a node risk preference, not a governance parameter, so it has no on-chain surface.

The gate refuses new requests only. A paid stream that the node admitted before its chain reads went stale continues to serve. Its mid-stream pool re-check ([ADR 003 § Pool solvency and the refundable floor `M`](003-payments.md#pool-solvency-and-the-refundable-floor-m)) reads the held projection and applies its usual verdict. The node counts each re-check on stale state in `decdn_serve_pool_recheck_stale_total` and logs a throttled warning. Three limits bound the exposure of such a stream: the per-channel credit window, the voucher interval, and the on-chain `redeem`, which pays at most the pool's remaining deposit. A stop on staleness would end every in-flight paid stream at each chain outage past the grace window, and almost all of those streams are on solvent pools.

A node with no chain configured (development and test) runs no notice-list sync, so the runtime wires no freshness clock and the gate is inactive. The pool-solvency guards use the same fail-open shape when no chain is present.

### Local Denylist

Each node supports a local denylist in config:

```toml
[content]
regions = ["DE"]                  # extra followed regions (§ Followed regions); restart required
denied_hashes = [
    "abcdef1234...",              # bare 64-char lowercase hex, as in cache.pinned_hashes
]
```

Hashes take the same bare 64-character lowercase-hex form as `cache.pinned_hashes`, so an operator has one hash spelling across the whole config file. An invalid entry fails startup. A typo in a takedown must not silently leave content served.

The denylist holds plaintext hashes. It is local to the node and needs no chain action. It covers an operator that receives a direct legal notice for its own node, and an operator that removes content it finds objectionable. The refusal predicate consults it beside the tag set, so a local entry refuses the hash on the serve path, the DHT republisher, the fill paths and the in-flight re-check. Removing an entry and reloading lifts the refusal.

The list is hot-reloadable (`decdn node reload` or SIGHUP). This is load-bearing: [§ One-hour removal orders](#one-hour-removal-orders) makes this the only mechanism sized to a sub-day statutory deadline, and a restart-only denylist would put a daemon bounce, which drops every in-flight paid stream, on the critical path of a legal order.

### One-hour removal orders

Some statutory regimes bind the operator that receives a removal order to a sub-day deadline. The one-hour clock of the EU Terrorist Content Online Regulation is the tightest. The receiving operator discharges such an order on its own node: it adds the hash to its [local denylist](#local-denylist), which takes effect on the next reload with no restart, no propagation step and no governance round-trip. This is the fastest removal path the protocol offers. It is entirely within the recipient's control, and it binds exactly what the order binds: the recipient's own serving.

A removal order reaches one operator, not every node. For network-wide removal, the publisher stops attesting the content, and the emergency authority suspends the namespace when the publisher does not respond ([§ Namespace suspension](#namespace-suspension)). The suspension takes effect at each node's next seat-set read ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)).

### StreamRequest Response

A node refuses a hash on a followed regional list with `Declined` ([ADR 005 § Open-time refusal classes](005-protocol.md#open-time-refusal-classes)). The same code covers the local denylist and a blob the operator withdrew with no list entry behind it (a manual `decdn node evict`, or a stored-corruption quarantine, [ADR 040](040-cache-policy.md#pinning-durable-operator-evict-and-the-open-stream-pin-stay-engine-enforced)). A client able to tell these sources apart could map an operator's private legal exposure by sending requests. The distinction survives only in the operator's own metrics (`decdn_serve_stream_rejected_hash_denied_total` for the local list, `decdn_serve_stream_rejected_chain_hash_denied_total` for a regional list), which no client can read.

A client removes the refusing node for this hash for the rest of the fetch, and tries other nodes. A regional list binds only the nodes that follow it, and a local entry binds only one node. When no node serves the hash, the client also asks the origins of its namespace ([ADR 012 § Origin fallback](012-client.md#origin-fallback)). An honest origin refuses a hash on a list that it follows, as any node does. When every candidate refuses `Declined`, the fetch ends early with "no node will serve this" ([ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail)).

### Gateways

An HTTP gateway ([Appendix: Public HTTP Gateway](appendix-gateway.md#appendix-public-http-gateway)) keeps a cache, so it follows regional lists too. It runs the same snapshot and ledger poll as a node ([§ Enumerating the deny-set](#enumerating-the-deny-set), [§ Following the mutation ledger](#following-the-mutation-ledger)). A gateway has no `regionHint` on chain. It follows the list of its own configured region (`--region` or `identity.region`) and of each region in `[content] regions`. A public gateway serves content from anyone to anyone, so it must follow at least one region: a public gateway with no region does not start. A loopback gateway serves one user's own requests, so it can run with no region, and then it follows no list.

The gateway reads its first snapshot before it serves. A gateway that cannot read the snapshot does not start. A failed poll keeps the tag set that the gateway holds.

A request for a listed hash gets HTTP 451. The gateway checks the hash before a pull and before a cache read. It checks the requested hash and the hash of each entry that it serves, so a listed manifest refuses its whole bundle. On each pass the gateway also gives the tag set to its cache and evicts each held blob whose tag is listed. A later `removeTag` lifts the refusal and leaves the eviction in place.

## Consequences

### Positive

- Global removal needs no list: the publisher withdraws through its attestations, and the emergency authority and the foundation back it up through the seat set.
- No on-chain list names a fetchable hash. A tag tells a reader nothing unless the reader already knows the hash, and an add transaction opens no fetch window.
- A node tests tags locally and never sends a content hash to its RPC provider.
- Regional bodies act without a vote, which matches the speed of real-world legal processes.
- An operator with obligations in several jurisdictions follows each of their lists through local config.
- The local denylist preserves operator autonomy for direct legal notices.
- Origin assignment gives publishers a protocol-level way to commit specific operators to serve their content. The operator-set size is a publisher decision, not a contract-enforced floor.
- Namespace 0 (`namespaceId == 0`) has no authorized origins. Only registered namespaces carry a DAO-authorized origin set, so on-chain state is bounded by the number of namespaces rather than by content volume.

### Negative

- A tag matches exact copies only. A trivial re-encoding needs a new notice. Content-agnostic blobs have no protocol-level fix for this.
- Node region is self-reported and unverified. Regional compliance relies on the operator's legal incentive, not on cryptographic enforcement.
- The foundation becomes a content-moderation body for origin seats and regional-body registration. This needs off-chain processes (abuse intake, legal review) that the protocol does not define.
- Multiple regional bodies add coordination overhead for the foundation.
- Removed content stays content-addressable and verifiable off-network. Removal stops CDN serving. It does not prevent redistribution by other means.
- Origin assignment places positive node-role authorization in the foundation's scope. Capture risk and operator-concentration risk are foundation concerns.
- The cache-only role is permissionless per [ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh). The origin role is vetting-gated for registered namespaces through `OriginAssignment`, and namespace 0 has no origin role at all. Reliable retrieval requires the requester to know the namespace.
- A wrongful regional entry has no fast relief path when its body does not act. The only route is the foundation replacing the body, and the content stays unservable in that region until it does.

## Governance Process (Off-Chain)

The minimum viable process at launch:

1. A `takedown@` contact address is published alongside the node registry.
2. A notice that applies everywhere goes to the publisher, which withdraws the content: its origins stop attesting the hash, or it unseats its origins.
3. When the publisher does not respond and the content must leave at once, the emergency authority suspends the namespace with `suspendNamespace` and a `noticeDigest` of the notice.
4. The foundation unseats origins with `removeOrigin` and un-vets the publisher to keep content off the network past a suspension.
5. A notice that applies in one jurisdiction goes to that region's registered body, which lists the tag with `addTag` and the notice digest.
6. A disputed regional entry goes to its body, which removes it with `removeTag`. The foundation replaces a body that does not act ([§ Removing a wrongful entry](#removing-a-wrongful-entry)).
