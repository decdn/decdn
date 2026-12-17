# Pay for your users' downloads

A publisher pays for its users' downloads from a `PaymentPool` it owns. Each
user's app holds its own download key. Your backend signs a *capability* for
that key, and the app pays nodes with vouchers the key signs. No deCDN service
runs between your backend and the app.

```text
 user's app                       your backend                        chain
┌──────────────────────┐  your   ┌───────────────────────────┐
│ its own download key │ ──API─▶ │ checks the user, signs a  │
│ decdn get / bindings │ ◀────── │ dcap1: capability for the │      PaymentPool
└──────────┬───────────┘ token   │ app's key (issuer key)    │      (your pool)
           │                     └───────────────────────────┘          ▲
           │ pays nodes with vouchers the download key signs            │
           ▼                                                            │
      deCDN nodes ─────────────── redeem the vouchers ─────────────────┘
```

A capability is an EIP-712 grant that the pool owner or an issuer signs: "key
`S` may spend up to `cap` from pool `P` until `expiry`"
([ADR 003 § EIP-712 Voucher Signature](../adr/003-payments.md#eip-712-voucher-signature)).
The `dcap1:` token carries it. Signing one costs no transaction and locks no
deposit. A node registers it on-chain the first time it redeems a voucher from
`S`. A later capability for the same key raises the registered cap and expiry
to the larger of each field, and what the key has spent stays
([ADR 003 § Capability delegation](../adr/003-payments.md#capability-delegation)).
So your backend renews a key with a capability that raises its cap or its
expiry and lowers neither. The cap is cumulative: it counts what the key has
already spent, so to let a key spend $1 more, sign its old cap plus $1.

## Set up the pool

1. Make a wallet for the pool owner (`decdn key-gen`), fund it with gas and
   USDC, and open the pool once with `decdn pool open`. Note the pool id.
2. Give your backend its own hot key, a secp256k1 EOA, and make it an issuer
   once from the owner: `decdn pool set-issuer --pool-id 0x… --issuer 0x<backend key address>`.
   An issuer signs capabilities and nothing else. Closing and reclaiming the
   pool stay with the owner, whose key can stay cold (a hardware wallet or a
   Safe).

To rotate the backend key, `set-issuer` the new key, move your backend to it,
then `decdn pool revoke-issuer` the old one. Nodes refuse a capability from a
revoked key as soon as they read the revocation. Capabilities they took before
it stay redeemable for the pool's dispute window.

## Sign a capability

Your backend decides who gets a capability, and for how much and how long.
Sign it for the address of the app's download key:

- **Rust**, with `decdn-incentive` (`Capability::sign_async` for a remote
  signer such as a KMS):

  ```rust
  use decdn_incentive::{Capability, CapabilityGrant, voucher_domain};

  let signed = Capability { signer, spending_cap, pool_id, expiry }
      .sign(&issuer_key, &voucher_domain(chain_id, payment_pool))?;
  let token = CapabilityGrant::from_signed_capability(&signed).to_token();
  ```

- **CLI**, with the owner or issuer keystore:

  ```bash
  decdn pool assign --pool-id 0x… --signer 0x<download key address> \
    --cap-micro-usdc 1000000 --expiry-secs 86400
  ```

  It reads the chain first and prints no token when the keystore is neither
  the owner nor an active issuer of the pool. `--offline` skips that read,
  for a machine with no network or a key whose `set-issuer` has not landed
  yet.

- **Other languages**: sign the `Capability` struct under the `PaymentPool`
  domain with any EIP-712 signer. The contract checks the signature with
  `ecrecover`, so the key must be an EOA, and the signature must be low-`s`:
  normalize it when your signer, such as a KMS, does not. Then write the
  token: `dcap1:` followed by the base64url, without padding, of 133 bytes,
  which are the pool id (32), the signer (20), the cap and the expiry (8 each,
  big-endian) and the `r‖s‖v` signature (65), with `v` 27 or 28.
  [ADR 003 § Capability token](../adr/003-payments.md#capability-token-dcap1)
  specifies it and has test vectors to check your code against.

`spending_cap` is in micro-USDC (`1000000` is $1). `expiry` is a Unix time in
seconds.

## Download with it

The app pays with its download key and the token:

- **CLI**: `decdn get <uri> --capability <token> --keystore <download key>`.
- **App bindings** (the `decdn` package for Python, the `@decdn/client` package
  for Node.js ([its readme](../crates/napi/README.md)), and `decdn-ffi` for
  Kotlin and Swift, built as its crate docs show):
  `Client.get(uri, out, key, funds, listener)`, where
  `funds` is `Funds.CAPABILITY(token)`. (Names here are the Python ones.
  Kotlin has `Funds.Capability(token)`, and Swift `.capability(token: token)`.
  Node.js takes the last three as one object:
  `client.get(uri, out, { key, funds: { capability: token }, onRunningLow })`.)
  The app asks your backend for the token with the key's address,
  `address_of(key)`.
  `funds` has no default: an app that got no token cannot spend the key's own
  USDC by leaving it out. The listener's `running_low` hears once of each
  capability that runs low, while the download goes on. The app then asks
  your backend for a new one and hands it to `Download.swap(key, capability)`.
  The download goes on under it, with no byte fetched or paid twice
  ([ADR 039 § Client SDK funding signal](../adr/039-multi-source-parallel-fetch.md#client-sdk-funding-signal)).
  Once nothing is left to pay with, the download waits a minute for a swap,
  then fails with `NewCapability`. When the capability still covers the work
  but the pool cannot pay, it fails at once with `PublisherPool`: keep the
  pool topped up. Either way, the same `get` later resumes from what reached
  the disk.

  `Client.stream(uri, key, funds, listener)` reads a blob, or one file of
  a bundle, without a destination: `BlobReader.read(offset, max_bytes)` at any
  offset, and `size()`. A player that seeks pays for what it plays and a
  read-ahead at each place it plays from, not for a long stretch it skips. `swap` and `running_low` work as for a
  download. After `NewCapability`, the next read goes on once `swap` handed the
  reader a new one. A reader whose capability could not pay for the bundle's
  file list has ended: open another. End one with `finish()`, which reports a
  deposit that may not have arrived.

  The downloads and readers of one key run one after another, and an open
  reader holds its key. Give what must run at once a key each, with a
  capability each. A swap to a key in use fails with `KeyInUse`.

How long a download key lives, and whether it survives a restart, is the app's
choice. A new key needs a new capability.

For downloads with no app of your own, [decdn/onramp](https://github.com/decdn/onramp)
is a reference onramp: a gate page and the `decdn.sh` / `decdn.ps1` installers.
It signs its capabilities itself, with an issuer key.

## What your backend owns

deCDN checks only the signatures. Your backend owns who gets a capability,
rate limits, and the cap and lifetime it signs. If the issuer key leaks, the
loss is at most the pool's balance plus what
[`decdn pool top-up --watch`](#keep-the-pool-topped-up) can still add from its
wallet. Keep the pool small, and let the keeper refill it, to keep that bound
tight.

## Keep the pool topped up

`decdn pool top-up --watch`, the keeper, checks the pool's remaining balance
every `--interval-secs` and, below `--low-water-micro-usdc`, tops it up by
`--amount-micro-usdc` from the keystore's wallet. The keystore must own the
pool or be one of its issuers, so the issuer key can run it. Give that key
only the USDC you are willing to refill with. What it adds belongs to the
pool: `reclaim` refunds the unspent rest to the pool's owner, not to the key
that topped it up.

```bash
DECDN_KEYSTORE_PASSWORD_FILE=/run/secrets/keystore-password \
decdn pool top-up --pool-id 0x… --keystore /path/to/keystore.json \
  --watch --low-water-micro-usdc 5000000 --amount-micro-usdc 20000000 \
  --metrics-listen 127.0.0.1:9091
```

| Flag | Default | Meaning |
|---|---|---|
| `--amount-micro-usdc` | required | Amount each top-up adds |
| `--low-water-micro-usdc` | required | Top the pool up below this balance |
| `--interval-secs` | `3600` | How often the balance is checked |
| `--metrics-listen` | off | Serve `GET /metrics` on this address |

It logs each check's failures and each top-up to stderr at `info`; `-v`,
`--log-level` or `RUST_LOG` choose another level.

A top-up it could not confirm holds further top-ups until its nonce is settled
on-chain, so a refill is never escrowed twice. The hold lives in memory, so a
restart forgets it.

Every chain request it makes ends within ten seconds, so an RPC that stops
answering fails the check, which is logged, counted in
`decdn_pool_keeper_failures_total` and tried again at the next interval. A
`topUp` whose send request gets no answer may still have been broadcast, so
it is held like any other top-up it could not confirm.

It stops on Ctrl-C or SIGTERM. A top-up already sent runs to its end first,
which takes at most about eight minutes (an approve and a `topUp`, each waiting
up to three minutes for its receipt, and each of their other chain requests
up to ten seconds); a second Ctrl-C or SIGTERM abandons the
wait. Give its supervisor a stop timeout that long: Docker's default of ten
seconds can kill it between the approve and the `topUp`. It exits with an
error when its keeper task fails, and when it stops while a top-up is held
(the error names its transaction) or abandoned: check the wallet's latest
transactions on-chain before starting it again.

The `decdn` container image runs it too. Mount the keystore and its password
(the image runs as uid 1000, so that user must be able to read them), publish
the metrics port, and give it the stop timeout:

```bash
docker run -d --stop-timeout 480 \
  -v /srv/decdn/keystore.json:/run/secrets/keystore.json:ro \
  -v /srv/decdn/keystore-password:/run/secrets/keystore-password:ro \
  -e DECDN_KEYSTORE_PASSWORD_FILE=/run/secrets/keystore-password \
  -p 127.0.0.1:9091:9091 \
  ghcr.io/decdn/decdn pool top-up --pool-id 0x… \
    --keystore /run/secrets/keystore.json \
    --watch --low-water-micro-usdc 5000000 --amount-micro-usdc 20000000 \
    --metrics-listen 0.0.0.0:9091
```

With `--metrics-listen`, its view is at `GET /metrics`:

| Metric | Meaning |
|---|---|
| `decdn_pool_keeper_remaining_micro_usdc` | Balance at the last read |
| `decdn_pool_keeper_last_check_unix` | Last successful balance read |
| `decdn_pool_keeper_last_topup_unix` | Last successful top-up |
| `decdn_pool_keeper_topups_total` | Successful top-ups |
| `decdn_pool_keeper_failures_total` | Failed reads and top-ups |
| `decdn_pool_keeper_topup_unconfirmed_since_unix` | A held top-up's start time, 0 when none |
