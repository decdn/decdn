# decdn-seal

Part of [deCDN](https://github.com/decdn/decdn) — a decentralized CDN where nodes cache and serve BLAKE3-addressed blobs over [iroh](https://iroh.computer) QUIC, and clients pay per megabyte in USDC with off-chain vouchers backed by a shared on-chain payment pool.

> **Status: early implementation.** deCDN runs a public testnet on Arbitrum Sepolia and is pre-mainnet. Wire formats, APIs and on-chain interfaces change without compatibility shims until mainnet.

The sealed-blob format: a 26-byte header followed by 64 KiB chunks of ChaCha20-Poly1305
ciphertext. A publisher's master key and a per-object content id derive one key per epoch
(a run of chunks, not a span of time), so a holder of an epoch key reads exactly one epoch
of one object. The cipher is symmetric, so a key holder can also encrypt: the blob's BLAKE3
hash, when the reader got it from the publisher, is what shows that the bytes are the
publisher's.

The `grant` feature adds the publisher's key server: given a participant's X-Wing key, a
content id and an epoch that the application's entitlement allows, it answers with the epoch
key HPKE-wrapped to that participant and signed with both Ed25519 and ML-DSA-44. Each
public-key step pairs a classical and a post-quantum primitive (X-Wing is X25519 +
ML-KEM-768), and a grant needs both halves. A participant keeps every epoch key it was
granted: the server can withhold only the epochs it has not granted yet.

A leaf crate: no other `decdn-*` crate, no async runtime, no networking.

## Example

```rust
use std::io::{Read as _, Write as _};

use decdn_seal::{KeySet, MasterKey, OpenReader, SealWriter};

let master = MasterKey::generate()?;

// Seal a stream. `0` puts the whole blob in one epoch.
let mut writer = SealWriter::new(Vec::new(), &master, 0)?;
writer.write_all(b"hello")?;
let blob = writer.finish()?;

// Open it as a stream. A participant holds epoch keys instead of the master key.
let mut plaintext = Vec::new();
OpenReader::new(blob.as_slice(), blob.len() as u64, KeySet::from(master))
    .read_to_end(&mut plaintext)?;
assert_eq!(plaintext, b"hello");
```

`decdn_seal::seal` and `decdn_seal::open` do the same on whole buffers. The
crate docs walk through a key-server grant under the `grant` feature.

## Test vectors

[`testdata/vectors.txt`](https://github.com/decdn/decdn/blob/main/crates/seal/testdata/vectors.txt)
holds known answers for both formats. `testdata/vectors.py` computes them with no code of
this crate.

## License

Licensed under either of [Apache-2.0](https://github.com/decdn/decdn/blob/main/LICENSE-APACHE)
or [MIT](https://github.com/decdn/decdn/blob/main/LICENSE-MIT) at your option.
