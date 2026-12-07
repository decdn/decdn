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
with the owner. Anyone can top up an open pool, so the keeper tops it up from
the sponsor key's own USDC. To rotate the sponsor key, `set-issuer` the new key,
then `decdn pool revoke-issuer` the old one: capabilities the old key signed
stay redeemable for the pool's dispute window.
3. Read the bearer token from `<data-dir>/sponsor/token` (created on first
   start, owner-only), or pass `--token-file` with your own 64-hex-character
   token. Give it to your backend.

The `decdn` container image runs it too: `docker run ghcr.io/decdn/decdn sponsor …`.

| Flag | Default | Meaning |
|---|---|---|
| `--listen` | `127.0.0.1:8090` | Address the API listens on |
| `--token-file` (`DECDN_SPONSOR_TOKEN_FILE`) | `<data-dir>/sponsor/token` | Bearer token, created if missing |
| `--pool-id` (`DECDN_SPONSOR_POOL_ID`) | required | The pool capabilities spend from |
| `--low-water-micro-usdc` | off | Top the pool up below this balance |
| `--refill-micro-usdc` | off | Amount each top-up adds |
| `--watch-interval-secs` | `3600` | How often the keeper checks the balance |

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

## In your own app

The client SDK's `sponsored::SponsoredClient`
([docs](https://docs.rs/decdn-client/latest/decdn_client/sponsored/)) makes the
throwaway key, pulls, and asks for another token when one runs out. Your app
gives it three things:

- The network to download from: RPC URLs, chain ids and contract addresses (the
  testnet's are in `contracts/deployments/421614.json`). Your users get the RPC
  URLs with the app, so use ones you can make public.
- A private directory for its key and payment records. Let the client create it,
  and keep it out of device backups.
- A function that takes an address and returns a token. Have it call your
  backend, and the backend call `POST /v1/capabilities` with that address as
  `signer`.

Nodes set their own prices. `max_rate_per_mb` limits what the client pays for a
MiB, in micro-USDC.

The function runs while a download waits, so do not ask more of the user there
than you want to ask mid-download. One token pays for every download until its
`spending_cap` is spent or it expires, so set both to cover the downloads you
expect. Each new token is for a new address. The client can also ask again for
an address you already answered, when the call was cut short or it could not
check the token: answer it again.

## What it protects, and what it leaves to you

`decdn sponsor` signs whatever terms a caller with the token asks for. It does
no rate limiting, TLS, CORS or gating: run it on loopback or a private network,
behind your backend and whatever proxy that backend already uses. Anyone who
reaches it with the token can spend the pool, so the pool's balance, plus what
the keeper can still add, is what a leaked token can lose. Keep the pool small
and let the keeper refill it if you want that bound tight.

## The keeper

With `--low-water-micro-usdc` and `--refill-micro-usdc`, a keeper checks the
pool's balance every `--watch-interval-secs` and, below the low-water mark,
tops it up by the refill from the keystore's wallet. A top-up it could not
confirm holds further top-ups until its nonce is settled on-chain, so a refill
is never escrowed twice. The keeper's view is in `/metrics`:

| Metric | Meaning |
|---|---|
| `decdn_sponsor_capabilities_issued_total` | Capabilities handed out |
| `decdn_sponsor_request_errors_total{code}` | Requests answered with an error |
| `decdn_sponsor_pool_remaining_micro_usdc` | Balance at the last read |
| `decdn_sponsor_pool_last_check_unix` | Last successful balance read |
| `decdn_sponsor_pool_last_topup_unix` | Last successful top-up |
| `decdn_sponsor_pool_topups_total` | Successful top-ups |
| `decdn_sponsor_pool_keeper_failures_total` | Failed reads and top-ups |
| `decdn_sponsor_pool_topup_unconfirmed_since_unix` | A held top-up's start time, 0 when none |
