# Glossary

Terms used across multiple ADRs. Each entry links to the section that defines it.

## Wire protocol & content

| Term | Definition |
| --- | --- |
| **Blob** | A content-addressed byte sequence identified by its BLAKE3 hash ([ADR 002](002-content-addressing.md#adr-002-content-addressing)). |
| **Chunk** | The 1024-byte BLAKE3 hash-tree leaf ([ADR 038](038-bao-verified-range-streaming.md#adr-038-bao-verified-range-streaming-on-cdnclientv1)). Distinct from **Payment chunk**. |
| **Namespace** | A publisher-owned `uint256` identifier for a content set and the unit of origin seating; `0` names no namespace ([ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces)). |
| **Publisher** | An Ethereum address that owns at least one namespace in `PublisherRegistry` ([ADR 002 § Publisher Identity and Namespaces](002-content-addressing.md#publisher-identity-and-namespaces)). |
| **NodeId** | An iroh public key, the on-wire identity of a node, claimed on-chain by its operator ([ADR 001](001-network.md#adr-001-network-topology-and-peer-mesh)). |
| **Node** | A registered participant that caches and serves blobs ([ADR 042 § What participation gates](042-participation-and-capacity-burn.md#what-participation-gates)). |
| **Client** | A lightweight QUIC endpoint that streams content and pays per MB ([ADR 012](012-client.md#adr-012-client-architecture-bootstrap-and-trust-model)). |
| **Discovery open** | A `cdn/client/v1` stream with no voucher that returns a node's signed quote, proven size and coverage ([ADR 005 § Discovery opens](005-protocol.md#discovery-opens)). |
| **Origin-backed node** | A node configured with an object store, NFS mount or local disk as its origin backend ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)). |
| **Origin attestation** | A seated origin's signed, expiring statement that it serves a hash in a namespace ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). |
| **Route** | A 32-byte object that maps one URL path of a custom host to one BLAKE3 hash ([Public HTTP Gateway § Routes](appendix-gateway.md#routes)). |
| **Routes root** | The bucket of a custom host's routes, apart from the origin root, that the host's DNS record names ([Public HTTP Gateway § Routes root](appendix-gateway.md#routes-root)). |
| **ALPN** | Application-Layer Protocol Negotiation, which names the protocol of a QUIC connection ([ADR 005](005-protocol.md#adr-005-wire-protocol)). |

## Payments

| Term | Definition |
| --- | --- |
| **Payment token** | The settlement asset of the dual-currency model, which is USDC ([ADR 003](003-payments.md#adr-003-payment-model)). |
| **Governance token** | The participation and governance asset of the dual-currency model, which is TOKEN ([ADR 026](026-tokenomics.md#adr-026-tokenomics)). |
| **Pool** | One funded `PaymentPool` deposit that backs vouchers from many capped signers to many nodes ([ADR 003 § PaymentPool](003-payments.md#paymentpool)). |
| **Capability** | An owner-signed, capped and expiring authorization of a voucher signer ([ADR 003 § Capability delegation](003-payments.md#capability-delegation)). |
| **Voucher** | A signed, node-addressed, cumulative off-chain payment message ([ADR 003 § EIP-712 Voucher Signature](003-payments.md#eip-712-voucher-signature)). |
| **Chain root / preimage** | The hash chain that meters delivery between voucher signatures ([ADR 003 § Hash-chain metering (PayWord)](003-payments.md#hash-chain-metering-payword)). |
| **Payment chunk** | The 1 MiB payment quantum ([ADR 003 § Chunk Cadence](003-payments.md#chunk-cadence)). Distinct from **Chunk**. |
| **TOKEN** | The protocol's fixed-supply ERC-20, burned from operator deposits ([ADR 026](026-tokenomics.md#adr-026-tokenomics)). |
| **USDC** | Native 6-decimal USDC, one immutable address per pool deployment ([ADR 003](003-payments.md#adr-003-payment-model)). |
| **Governance chain** | Ethereum L1, which holds TOKEN, deposits, governance and the fee path ([ADR 016 § Deployment Tiers](016-contract-interactions.md#deployment-tiers)). |
| **Payment chain** | An admitted EVM chain that holds only `PaymentPool` and USDC ([Appendix: Governance Chain and Payment Chain Admission](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission)). |
| **Sweep** | The bridge message that carries the protocol share from a payment chain to the governance chain ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)). |
| **Bridge adapter** | A stateless governance-chain contract that receives sweeps and calls `FeeRouter.deposit` ([ADR 016 § Bridge adapters](016-contract-interactions.md#bridge-adapters)). |
| **Protocol share** | The part of each redemption that the operator does not receive, which leaves in a sweep ([ADR 026 § Fee split](026-tokenomics.md#fee-split)). |

## Tokenomics & incentives

| Term | Definition |
| --- | --- |
| **Deposit** | An operator's TOKEN in `OperatorRegistry`, which pays the burn ([ADR 042 § The deposit](042-participation-and-capacity-burn.md#the-deposit)). |
| **Burn** | The per-epoch charge on a participating operator's deposit ([ADR 042 § The burn](042-participation-and-capacity-burn.md#the-burn)). |
| **`k`** | The burn share of TOKEN supply per Mbps per epoch ([ADR 042 § k](042-participation-and-capacity-burn.md#k)). |
| **`scaleK`** | The only setter of `k` ([ADR 042 § k](042-participation-and-capacity-burn.md#k)). |
| **Rate index** | The cumulative burn rate per Mbps that the lazy charge reads ([ADR 042 § The rate index and the lazy charge](042-participation-and-capacity-burn.md#the-rate-index-and-the-lazy-charge)). |
| **Participation / participating operator** | A registered operator whose deposit paid the epoch's burn ([ADR 042 § Participation](042-participation-and-capacity-burn.md#participation)). |
| **Lapse** | The sticky end of participation at the first epoch the deposit cannot pay ([ADR 042 § Lapse](042-participation-and-capacity-burn.md#lapse)). |
| **Floor (`minDeclaredMbps`)** | The least capacity an operator pays for ([ADR 042 § The floor](042-participation-and-capacity-burn.md#the-floor)). |
| **`migrate`** | The move of an EOA operator's registration to a fresh address ([ADR 042 § Migrate](042-participation-and-capacity-burn.md#migrate)). |
| **Origin** | A registered node that a vetted publisher seats, with no deposit ([ADR 042 § Origins](042-participation-and-capacity-burn.md#origins)). |
| **BetaToken** | The closed beta's TOKEN, with restricted transfers ([ADR 042 § Beta TOKEN](042-participation-and-capacity-burn.md#beta-token)). |
| **Fee recipient** | The address that `FeeRouter` pays every deposit to ([ADR 026 § Fee split](026-tokenomics.md#fee-split)). |
| **Capacity voting weight** | Vote weight from the capacity an operator burns for, capped by a share of the network, with each unit ramped over the time the operator paid for it ([ADR 036 § Formula](036-capacity-voting-weight.md#formula)). |
| **`poke`** | The permissionless call that settles operators' charges through the current epoch ([ADR 042 § The capacity total](042-participation-and-capacity-burn.md#the-capacity-total)). |
| **Epoch** | The 1-week unit of the capacity burn and the capacity history ([ADR 042 § Epochs](042-participation-and-capacity-burn.md#epochs)). |
| **FeeRouter** | The governance-chain contract that pays each deposit to the fee recipient ([ADR 016 § Contract: FeeRouter](016-contract-interactions.md#contract-feerouter)). |

## On-chain enforcement

| Term | Definition |
| --- | --- |
| **`OperatorRegistry`** | The governance-chain contract that records NodeId claims and deposits and answers participation reads ([ADR 016 § Contract: OperatorRegistry](016-contract-interactions.md#contract-operatorregistry)). |
| **Sensitive proposal** | A proposal that changes the fee recipient or who may act on the protocol ([ADR 009 § Sensitive proposals](009-governance.md#sensitive-proposals)). |
| **Canceller multisig** | The multisig that can cancel a queued Timelock operation ([ADR 009 § Canceller](009-governance.md#canceller)). |
| **`PublisherRegistry`** | The registry of namespace ownership and lifecycle ([ADR 002 § Contract: PublisherRegistry](002-content-addressing.md#contract-publisherregistry)). |
| **`OriginAssignment`** | The contract that gates the origin role per namespace ([ADR 011 § Origin Assignment Authority](011-content-takedown.md#origin-assignment-authority)). |
| **StreamResponse signature** | The operator's EIP-712 signature (`operator_sig`) on every `StreamResponse` ([ADR 005 § Signer binding](005-protocol.md#signer-binding)). |
