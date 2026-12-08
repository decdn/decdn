# decdn-cli

Part of [deCDN](https://github.com/decdn/decdn) — a decentralized CDN where nodes cache and serve BLAKE3-addressed blobs over [iroh](https://iroh.computer) QUIC, and clients pay per megabyte in USDC with off-chain vouchers backed by a shared on-chain payment pool.

> **Status: early implementation.** deCDN runs a public testnet on Arbitrum Sepolia and is pre-mainnet. Wire formats, APIs and on-chain interfaces change without compatibility shims until mainnet.

The user-facing `decdn` binary: `get`, `probe`, `node` administration, `key-gen`,
`config`, `pool`, `publish`, `origin`, `seal`, `gateway`, `dashboard` and
`self-update` subcommands. `gateway` serves `decdn:` URIs over HTTP: to a browser from
loopback, or with `--public-url` to anyone at a public origin, paid with the
capabilities pool owners register to its delegate key; `dashboard` serves one local
page of the host's `get` pulls, its gateway and its node; `publish point` gives a namespace
a stable host on such a gateway by signing a pointer to a bundle. `origin index <root>`
indexes a directory or `s3://` bucket in place, one `.decdn/{hh}/{hash}.meta` per distinct
file (`origin index <root> <path>...` indexes only the files at or below the paths), and
`origin bundle <root> <folder>` writes a folder's bundle manifest to
`<folder>/.decdn-bundle`. `self-update` replaces the binary with the latest release whose
`SHA256SUMS.minisig` verifies against one of the maintainers' minisign keys
embedded from the
[`minisign-*.pub`](https://github.com/decdn/decdn/tree/main/crates/cli) files.

```sh
cargo binstall --locked decdn-cli    # or: cargo install --locked decdn-cli
decdn config init
```

Container images are published as `ghcr.io/decdn/decdn` and `decdn/decdn`, with `decdn` as
the entrypoint.

Links no AWS SDK. The range verification the publish and fetch paths need lives in the
`iroh-blobs`-free `decdn-bao-range`, reached through `decdn-client`. The one blob store it
links is the `decdn gateway` cache, `decdn-cache` without its `s3` feature.

## License

Licensed under either of [Apache-2.0](https://github.com/decdn/decdn/blob/main/LICENSE-APACHE)
or [MIT](https://github.com/decdn/decdn/blob/main/LICENSE-MIT) at your option.
