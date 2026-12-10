# decdn-reputation

Part of [deCDN](https://github.com/decdn/decdn) — a decentralized CDN where nodes cache and serve BLAKE3-addressed blobs over [iroh](https://iroh.computer) QUIC, and clients pay per megabyte in USDC with off-chain vouchers backed by a shared on-chain payment pool.

> **Status: early implementation.** deCDN runs a public testnet on Arbitrum Sepolia and is pre-mainnet. Wire formats, APIs and on-chain interfaces change without compatibility shims until mainnet.

Local per-peer reputation scoring
([ADR 008](https://github.com/decdn/decdn/blob/main/adr/008-reputation.md)): an exponentially weighted moving average over
observed delivery outcomes, used to rank candidate peers. The store is generic over the peer
key; a deCDN node keys it by operator address.

Scores are strictly local. There is no gossip aggregation and no shared reputation state — a
node's view is built only from what it has itself observed, and it lives in memory only.

## License

Licensed under either of [Apache-2.0](https://github.com/decdn/decdn/blob/main/LICENSE-APACHE)
or [MIT](https://github.com/decdn/decdn/blob/main/LICENSE-MIT) at your option.
