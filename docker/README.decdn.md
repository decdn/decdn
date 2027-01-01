<!-- description: deCDN CLI: fetch, pull and publish BLAKE3-addressed content on deCDN, paid in USDC. -->
# decdn

The [deCDN](https://github.com/decdn/decdn) command-line client, for publishers and
clients. deCDN nodes cache and serve BLAKE3-addressed blobs over
[iroh](https://iroh.computer/) QUIC. The CLI pays them for every megabyte in USDC and
verifies every byte against its content hash. It covers `decdn get`,
`decdn publish …` and the rest of the `decdn` commands.

The network is a public testnet on Arbitrum Sepolia. Wire, config and storage formats
change without compatibility shims until the mainnet deployment.

## Quick start

```bash
docker pull decdn/decdn
docker run --rm decdn/decdn --help
```

Mount your key directory and a working directory:

```bash
docker run --rm -it -v ~/.decdn:/home/decdn/.decdn -v "$PWD":/work -w /work \
  decdn/decdn get decdn:<hash> -o blob.bin
```

With no arguments the container prints `decdn --help`. Any arguments replace that. The
image keeps its keystore and config in the `/home/decdn/.decdn` volume.

The image runs as uid 1000. If your host user has another uid, add
`--user "$(id -u):$(id -g)" -e HOME=/home/decdn`. Without a TTY, mount a file that holds
the keystore password and point `DECDN_KEYSTORE_PASSWORD_FILE` at it.

## Public gateway

The same image runs a public HTTP gateway behind a proxy that terminates TLS for
`decdn.link` and `*.decdn.link` (register the host on the Public Suffix List, so the
per-bundle sites' cookies stay apart). The gateway holds no keystore and no pool: it
pays with the capabilities a pool owner registers to it, so the container keeps no
secret and you can replace it with nothing to tear down:

```bash
docker run -d --name decdn-gateway -p 127.0.0.1:8080:8080 \
  -v ~/.decdn:/home/decdn/.decdn \
  decdn/decdn gateway --public-url https://decdn.link --listen 0.0.0.0:8080 \
  --region DE --metrics-listen 127.0.0.1:9100
```

`--region` is where the gateway runs. A public gateway follows the regional notice lists
of `ContentBlacklist` for that region and for each region in `[content] regions`, and
does not start without one. A listed blob answers `451` and leaves the cache. See
[`adr/appendix-gateway.md`](https://github.com/decdn/decdn/blob/main/adr/appendix-gateway.md#notice-lists).

Fund it from another machine, with the keystore of the pool's owner or of an issuer. The
command reads the gateway's pending key, signs it a capability scoped to your hosts
(`--host`, repeatable), and registers both:

```bash
decdn pool assign --pool-id 0x… --gateway https://decdn.link --host 7.decdn.link \
  --cap-micro-usdc 5000000 --expiry-secs 86400 \
  --watch --low-water-micro-usdc 1000000 --metrics-listen 127.0.0.1:9092
```

`--watch` keeps it running. Every `--interval-secs` (60 by default) it checks the gateway,
and registers a new capability when the gateway restarted, when less than
`--low-water-micro-usdc` is left, or when the current one nears its expiry. Without
`--watch` it registers one and exits. Run one process per gateway.

Under `--watch`, a compromised gateway can take the whole pool, not one cap: it can spend
a capability, report that it holds none, and get the next one. Give each gateway its own
pool, holding only what you are willing to lose there, and alert on a high rate of
`decdn_gateway_keeper_registrations_total`, which counts registrations by `reason`
(`missing`, `low_water`, `expiry`).

The same alert fires when the pool is short or closing, or the issuer is revoked: the
gateway refuses each capability with a `422`, the command logs an error, and
`decdn_gateway_keeper_failures_total` rises too. Check the pool on-chain first, since a
compromised gateway can answer `422` as well.

A scoped capability pays only for requests on its hosts: on `7.decdn.link`, for the bundle
that your signed pointer names, and on a custom host, for what its DNS record and routes
name. The gateway cache serves repeated requests with no new spend. Every registration
carries terms that the same key signs: the hosts, at most 16, and the size limits. To fund
any content anyone asks this gateway for, use `--any-host` instead.

A capability registers only when its pool can back it: 0.10 USDC left for it and for each one
the gateway holds from that pool, above 1 USDC. So one capability needs 1.10 USDC, and a
renewal needs 1.20 USDC until the old one expires. A `422` names the balance and what to add.
After that, the pool only has to stay open with 1.10 USDC left: the gateway checks it every 10
minutes, and drops all its capabilities when it does not.

`GET /_capability` lists the capabilities, and `GET /_status` also shows what each key
spent. The gateway pays with the first one that can pay, and tries one whose pull stopped
for funding last until it pays again. The keys live in memory, so a restarted gateway needs
new capabilities. The routes take no authentication; put it on the proxy if you want it.

`--metrics-listen` serves Prometheus text at `GET /metrics` on that loopback address, for
your scraper, and the gateway's state at `GET /_status` for `decdn dashboard --gateway`;
it answers only a loopback `Host`. The series and the state are listed in
[`adr/appendix-gateway.md`](https://github.com/decdn/decdn/blob/main/adr/appendix-gateway.md#metrics).

`gateway/cache` under the volume keeps what the gateway pulled, up to `--cache-mb`
(10 GiB by default), and serves a repeat request from it with no pull. A request no
capability can pay for gets `503` with the canonical `decdn:` URI to fetch with a paying
client. A bundle entry with a size in its manifest takes one `Range` (`curl -r`, a resumed
download, a BEP 19 webseed `url-list`): the response is `206` over exactly that window,
paid for by the chunk-group-aligned span around it.

A request the cache cannot answer pulls an object above 1 MiB only for a client with a
clearance, so pages, images and other small files load for anyone, embeds and crawlers
included. A browser earns a clearance by solving a short proof of work on an interstitial
page, which sets a 24-hour cookie for that site. Any other client gets `403` with the
`decdn:` URI. `--challenge-above-mb` sets the threshold, and each capability can set its
own in its terms (`--challenge-above-mb` of `decdn pool assign`), with `--max-blob-mb` for
the largest object it pays for. `--challenge-cost` and `--challenge-difficulty` set the work. See
[`adr/appendix-gateway.md`](https://github.com/decdn/decdn/blob/main/adr/appendix-gateway.md#challenge).

Every answer is readable from any origin (`Access-Control-Allow-Origin: *`), so a web page
or the [TypeScript SDK](https://github.com/decdn/sdk-typescript) in a browser fetches
straight from the gateway. `OPTIONS` is a preflight that admits `Range` on content and a
JSON `PUT` to `/_pointer` and `/_capability` on the bare host. Let the proxy pass `OPTIONS` and the gateway's CORS
headers through unchanged, and add none of its own: a second `Access-Control-Allow-Origin`
makes a browser refuse the answer. See
[`adr/appendix-gateway.md`](https://github.com/decdn/decdn/blob/main/adr/appendix-gateway.md#cross-origin-reads).

A namespace is a stable host, `https://<ns>.decdn.link/`, once its owner points it at a
bundle: `decdn publish point <ns> decdn:<hash>/ --gateway https://decdn.link` signs a
pointer with the namespace owner's keystore and `PUT`s it; the gateway checks the
signer against `PublisherRegistry.ownerOf` and keeps the pointer in `gateway/pointers`
under the volume. The registry comes from `--publisher-registry-address`, the config
file, or the built-in testnet. See
[`adr/appendix-gateway.md`](https://github.com/decdn/decdn/blob/main/adr/appendix-gateway.md#namespace-pointer).

To keep your own hostname and paths, run the gateway on that hostname with
`--namespace <ns>`: `decdn gateway --public-url https://downloads.example.com --region DE --namespace 7`.
The bare host then serves namespace 7's pointed bundle, so
`https://downloads.example.com/<path>` is `<path>` inside the bundle. Bundle the folder
that was your old URL root, and every old link keeps working. The gateway API keeps its
`/_` paths there, so `decdn publish point 7 … --gateway https://downloads.example.com` and
`PUT /_capability` work as before. A capability scoped to `downloads.example.com` pays for
these requests. The bare host answers no raw `/<hash>`; use `/_status` as the health check.

A shared gateway also serves other domains, with no restart. The domain's owner points it
at the gateway and names the namespace in DNS:

```text
www.example.com         CNAME  decdn.link
_decdn.www.example.com  TXT    "ns=7"
```

`https://www.example.com/` then serves namespace 7 as `https://7.decdn.link/` does, paid by
a capability scoped to `www.example.com`. The gateway caches each answer for up to 5
minutes. When it cannot refresh an answer, it serves the old one for up to 5 minutes more.
To keep a growing bucket's own paths, the record can also name a routes root,
`"ns=7 routes=https://routes.example.net/www"`, that `decdn origin routes` keeps in step
with the indexed bucket; a path's route then answers before the pointer's bundle. Its
`--cache-control` and `--copy-cache-control` flags set the `Cache-Control` that the gateway
returns with each file. To make gateways read every route again within about a minute,
write a new value of at most 256 bytes to `.decdn/purge` in the routes root after the
route changes, with any object store tool, for example
`date +%s | aws s3 cp --cache-control no-store - s3://<routes bucket>/www/.decdn/purge`. A
host with many busy paths takes longer, and so can a routes root behind a CDN. For the
certificate, let the proxy ask `GET /_host?domain=<name>` on the bare host before it requests
one on demand (Caddy's `on_demand_tls { ask … }`): it answers 200 only for a domain that names a
namespace. See
[`adr/appendix-gateway.md`](https://github.com/decdn/decdn/blob/main/adr/appendix-gateway.md#custom-hosts).

## Tags

| Tag | Points at |
|-----|-----------|
| `latest` | the newest stable release |
| `<version>`, e.g. `0.2.1` | that release |
| `<major>.<minor>`, e.g. `0.2` | the newest stable release in that minor line |

A prerelease (for example `0.3.0-rc.1`) gets only its exact version tag.

This image is built for linux/amd64 and linux/arm64. It is also on GitHub Container
Registry as [`ghcr.io/decdn/decdn`](https://github.com/decdn/decdn/pkgs/container/decdn),
with the same digest.

## Verify the image

A maintainer signs each release's image digest with GPG, and every tag is created only
after that signature. To pin the exact bytes, import the maintainer keys from
[`KEYS`](https://github.com/decdn/decdn/blob/main/KEYS) (`gpg --import KEYS`). Download
`decdn-image-digest.txt` and its `.asc` from the
[release](https://github.com/decdn/decdn/releases/latest), then run:

```bash
gpg --verify decdn-image-digest.txt.asc decdn-image-digest.txt
docker pull "decdn/decdn@$(cut -d@ -f2 decdn-image-digest.txt)"
```

[SECURITY.md](https://github.com/decdn/decdn/blob/main/SECURITY.md#verify-the-container-images)
has the key fingerprints to check against and the full steps.

## Related images

- [`decdn/decdn-node`](https://hub.docker.com/r/decdn/decdn-node): the node daemon, with
  this CLI beside it.

## Links

- [Source and README](https://github.com/decdn/decdn)
- [Documentation](https://docs.decdn.org)
- [Releases](https://github.com/decdn/decdn/releases)
- License: MIT OR Apache-2.0
