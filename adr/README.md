# deCDN: Protocol Specification

A decentralized CDN. Nodes cache and serve content-addressed blobs over iroh QUIC; clients pay per-MB via off-chain vouchers backed by a shared payment pool on a payment chain (any chain that meets the [admission rule](appendix-l2-deployment.md#appendix-governance-chain-and-payment-chain-admission)); participating operators compete on price and latency, with client-side verification, reputation, and a per-epoch capacity burn keeping the mesh honest.

This directory is the protocol's canonical specification. Each numbered file is an Architecture Decision Record (ADR) covering one component or invariant of the design. [`architecture.md`](architecture.md#architecture-overview) is the living overview: system diagram, ADR-by-ADR summaries, key invariants, trust assumptions, and the canonical reading order.

## Design principles

- **Content-addressed, location-independent.** Every blob is identified by its BLAKE3 hash. Delivery verification is inherent: the receiver hashes received bytes and rejects mismatches. Nodes are interchangeable as long as the hash matches.
- **Paid byte delivery, end to end.** Every byte transferred, client to node *and* node to node, is paid. There is no free-rider tier and no unpaid relay layer. Off-chain payment-token vouchers, backed by a shared pool on a payment chain, settle on that chain. The one exception is an operator's own peers: a node quotes zero to the NodeIds in its `payment.free_peers` list ([ADR 005 § Quote rules](005-protocol.md#quote-rules)).
- **Pay to participate, verify every byte.** An operator's node enters the DHT only in an epoch its TOKEN deposit paid for. A client protects itself against node misbehavior: it verifies the bytes and signs the price into each voucher. A node serves content only under a live origin attestation, so a publisher withdraws content network-wide. Honest nodes also follow their region's on-chain notice list.
- **Origin storage is opaque.** Origin-backed nodes hold canonical content in S3/R2/B2/NFS/local-disk backends, but no external origin URL is ever exposed. Bypassing the payment layer requires bypassing the network entirely.
- **Participation is priced per declared Mbps and consumed.** Each epoch, `OperatorRegistry` burns `max(declaredMbps, floor) × k × totalSupply` from each participating operator's deposit ([ADR 042](042-participation-and-capacity-burn.md#adr-042-participation-and-the-capacity-burn)). Operators earn from the bytes they serve. Holding TOKEN earns nothing and gives no vote.
- **Before mainnet, the protocol has one design.** ADRs read as the canonical specification, not as an iteration log. ADR bodies carry no rejected alternatives; git history holds earlier designs (see *Decision-record context* below).

## Reading order

Follow the thematic chapter order in [`architecture.md` § Reading Order](architecture.md#reading-order). It also lists the appendices.

## Glossary

Terms used across multiple ADRs are defined in [`glossary.md`](glossary.md#glossary), grouped into wire protocol & content, payments, tokenomics & incentives, and on-chain enforcement. `glossary.md` is compiled as its own chapter into both built PDFs.

## ADRs vs appendices

This directory contains two kinds of documents:

- **Core protocol ADRs** (`NNN-name.md`): invariants every conforming node, client, or contract must implement the same way for the network to function. These are the canonical specification.
- **Appendices** (`appendix-name.md`): patterns, reference implementations, operational guidance, and optional layers built **on top of** the protocol. Alternative implementations are acceptable.

Appendices are not numbered as ADRs, because they document optional patterns rather than core protocol decisions.

## Decision-record context

ADRs are **decision records**, and each one carries only the canonical design. ADR bodies have no `## Alternatives Considered` section, so the spec never reads as a debate transcript. A retired ADR is deleted, and its number is not reused. Git history keeps every earlier design and the rationale for each change.

## Contributing

See [CONTRIBUTING.md § Working with ADRs](../CONTRIBUTING.md#working-with-adrs) for ADR conventions, file naming, cross-reference checks, and the next-ADR-number protocol.

## Building the PDFs

Run `make` in `adr/` to build `adrs.pdf` (numeric order) and `adrs-book.pdf` (reading order). `make help` lists the targets. The [`Makefile`](Makefile) header names the dependencies and describes each build.
