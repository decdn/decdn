# `decdn sponsor`

`decdn sponsor` lets a publisher pay for its users' downloads. It holds a key
that owns a `PaymentPool` or is an *issuer* of one, and signs *capabilities* for
the users' download keys over a small HTTP API. Your backend decides who gets
one; `decdn sponsor` signs.

```text
 user's app or installer           your backend                    decdn sponsor          chain
┌──────────────────────┐  your   ┌──────────────────┐  bearer   ┌──────────────────┐
│ throwaway key        │ ──API─▶ │ checks the user, │ ─token──▶ │ signs a dcap1:   │ ──▶ PaymentPool
│ decdn get            │ ◀───── │ asks for a token │ ◀──────── │ capability       │     (your pool)
└──────────┬───────────┘ token   └──────────────────┘           └──────────────────┘
           │ pays nodes with vouchers the throwaway key signs
           ▼
      deCDN nodes
```

A capability is an EIP-712 grant the pool owner or an issuer signs: "key `S` may spend up to
`cap` from pool `P` until `expiry`", serialized as a `dcap1:` token. Signing one
costs no transaction and locks no deposit. A node registers it on-chain the
first time it redeems a voucher from `S`; a later capability for the same key
raises the registered cap and expiry to the larger of each field
([ADR 003 § Capability delegation](../adr/003-payments.md#capability-delegation)).

For downloads with no app of your own, [decdn/onramp](https://github.com/decdn/onramp)
is a reference onramp to fork: a gate page, the `decdn.sh` / `decdn.ps1`
installers, and the hand-off to `decdn sponsor`.

## Run it

1. Make a wallet for the pool owner (`decdn key-gen`), fund it with gas and
   USDC, and open the pool once with `decdn pool open`. Note the pool id.
2. Start the signer next to your backend:

   ```bash
   DECDN_KEYSTORE_PASSWORD_FILE=/run/secrets/keystore-password \
   decdn sponsor --pool-id 0x… --keystore /path/to/keystore.json
   ```

   It checks that the RPC serves the pool's chain and that the keystore owns
   the pool or is an issuer of it, then listens on `127.0.0.1:8090`. The chain
   flags are the ones every `decdn pool` command takes (`--pool`,
   `--pool-rpc-url`, …, or the config file); without them it uses the built-in
   testnet.

To keep the owner key cold (a hardware wallet or a Safe), give `decdn sponsor`
its own hot key and make it an issuer once from the owner:
`decdn pool set-issuer --pool-id 0x… --issuer 0x<sponsor key address>`. An
issuer signs capabilities and nothing else; closing and reclaiming the pool stay
with the owner. Anyone can top up an open pool, so
[`decdn pool top-up --watch`](#keep-the-pool-topped-up) can refill it from the
sponsor key's own USDC. To rotate the sponsor key, `set-issuer` the new key,
restart `decdn sponsor` on it, then `decdn pool revoke-issuer` the old one.
Nodes refuse a capability from a revoked key as soon as they read the
revocation. Capabilities they took before it stay redeemable for the pool's
dispute window.
3. Read the bearer token from `<data-dir>/sponsor/token` (created on first
   start, owner-only), or pass `--token-file` with your own 64-hex-character
   token. Give it to your backend.

The `decdn` container image runs it too: `docker run ghcr.io/decdn/decdn sponsor …`.

| Flag | Default | Meaning |
|---|---|---|
| `--listen` | `127.0.0.1:8090` | Address the API listens on |
| `--token-file` (`DECDN_SPONSOR_TOKEN_FILE`) | `<data-dir>/sponsor/token` | Bearer token, created if missing |
| `--pool-id` (`DECDN_SPONSOR_POOL_ID`) | required | The pool capabilities spend from |

## The API

Every `/v1` route needs `Authorization: Bearer <token>`.

| Route | Request | Success |
|---|---|---|
| `POST /v1/capabilities` | `{"signer": "0x…", "spending_cap": u64, "ttl_secs": u64}` | `200 {"token": "dcap1:…", "spending_cap": u64, "expiry": u64}` |
| `GET /v1/info` | | `200 {"chain_id": u64, "payment_pool": "0x…"}` |
| `GET /healthz` | | `200 {"ok": true}`, no token |
| `GET /metrics` | | Prometheus text, no token |

`spending_cap` is in micro-USDC (`1000000` is $1). `ttl_secs` counts from the
moment of signing. Errors are `{"error": "<code>"}`:

| Status | `error` | When |
|---|---|---|
| 400 | `bad_request` | a malformed body or signer |
| 400 | `zero` | a cap or TTL of 0 |
| 401 | `unauthorized` | a missing or wrong token |
| 404 | `not_found` | no such route |
| 500 | `internal` | signing failed |

```bash
curl -fsS -X POST http://127.0.0.1:8090/v1/capabilities \
  -H "Authorization: Bearer $(cat ~/.decdn/client/sponsor/token)" \
  -H 'content-type: application/json' \
  -d '{"signer":"0x…","spending_cap":1000000,"ttl_secs":86400}'
```

The user's client then pulls with the token: `decdn get <uri> --capability
<token> --keystore <their key>`, or the same through the client SDK.

## What it protects, and what it leaves to you

`decdn sponsor` signs whatever terms a caller with the token asks for. It does
no rate limiting, TLS, CORS or gating: run it on loopback or a private network,
behind your backend and whatever proxy that backend already uses. Anyone who
reaches it with the token can spend the pool, so the pool's balance, plus what
`decdn pool top-up --watch` can still add from its wallet, is what a leaked
token can lose. Keep the pool small and let that refill it if you want that
bound tight.

## Metrics

`GET /metrics` counts what the signer did:

| Metric | Meaning |
|---|---|
| `decdn_sponsor_capabilities_issued_total` | Capabilities handed out |
| `decdn_sponsor_request_errors_total{code}` | Requests answered with an error |

## Keep the pool topped up

`decdn pool top-up --watch`, the keeper, checks the pool's remaining balance
every `--interval-secs` and, below `--low-water-micro-usdc`, tops it up by
`--amount-micro-usdc` from the keystore's wallet. The keystore must own the
pool or be one of its issuers, so the sponsor key can run it. Give that key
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

It stops on Ctrl-C or SIGTERM. A top-up already sent runs to its end first,
which takes at most about six minutes (an approve and a `topUp`, each waiting
up to three minutes for its receipt); a second Ctrl-C or SIGTERM abandons the
wait. Give its supervisor a stop timeout that long: Docker's default of ten
seconds can kill it between the approve and the `topUp`. It exits with an
error when its keeper task fails, and when it stops while a top-up is held
(the error names its transaction) or abandoned: check the wallet's latest
transactions on-chain before starting it again.

With `--metrics-listen`, its view is at `GET /metrics`:

| Metric | Meaning |
|---|---|
| `decdn_pool_keeper_remaining_micro_usdc` | Balance at the last read |
| `decdn_pool_keeper_last_check_unix` | Last successful balance read |
| `decdn_pool_keeper_last_topup_unix` | Last successful top-up |
| `decdn_pool_keeper_topups_total` | Successful top-ups |
| `decdn_pool_keeper_failures_total` | Failed reads and top-ups |
| `decdn_pool_keeper_topup_unconfirmed_since_unix` | A held top-up's start time, 0 when none |
