# Appendix: Public HTTP Gateway

> **This is an appendix, not a core protocol ADR.** The public gateway is a
> paying client that other clients reach over HTTP. Nodes, pools and
> contracts see ordinary paid pulls and nothing else. An operator can run a
> gateway with a different policy, or none.

**Date:** 2026-10-24
**Status:** Accepted

## Context

A client that holds no key, no USDC and no `decdn` binary cannot fetch from
the network. A publisher has no URL to put in a release note. The public
gateway gives them one. It is the loopback gateway of
[Directory Bundles](appendix-bundles.md#appendix-directory-bundles) with no
token. Both gateways pay only with the [capabilities](#capabilities) that
pool owners register. A gateway holds no keystore, no pool and no payment
state on disk. The caps of its capabilities bound what it spends.

## Capabilities

A capability ([ADR 003 § Capability delegation](003-payments.md#capability-delegation))
lets a delegate key that the gateway holds spend from a pool. Thus a pool
owner funds a fleet of gateways with no funded wallet on each machine. A
machine can stop, and a new one takes its place, with nothing to tear down.

The gateway holds at most one pending key. No capability claims a pending
key yet. `GET /_delegate` returns the address of the pending key, and makes
the key when there is none. Thus two calls return the same address until a
capability claims the key. The next call then makes a new pending key.

`PUT /_capability` takes `{"capability": "dcap1:…", "terms": …}`. The
[terms](#scope) are required. The key that signs the capability signs them
too. They state what the capability pays for: `"any"` content or the content
of named hosts, and its [size limits](#size-limits). Thus a capability pays
for any content only when its signer says so. The capability names a key
that the gateway holds. Its signature must recover the on-chain owner of its
pool, or an issuer of the pool, on one of the configured `PaymentPool`
contracts. The gateway tries each configured contract in order, under the
capability domain of that contract. The first contract where the two agree
is the pool's contract, and every pull the capability pays for pays through
it. A pool is a pool id on one contract, because an owner's pool ids repeat
across contracts. A key holds at most one capability per pool. The gateway
answers:

| Status | When |
|--------|------|
| 201 | The capability is registered. The body names `expiry`, `pool` and `signer`, `hosts` for a scoped capability, and each size limit that the terms set. |
| 409 | The gateway does not hold the key, or the key holds a capability from this pool. |
| 422 | The body is not `{"capability", "terms"}`, the terms name no host, more than 16 hosts, or a host that is not a lowercase DNS name, `max_blob_mb` is zero, the cap is zero, the expiry is inside the expiry margin, a signature does not recover the key that it must, or the pool [holds too little](#what-a-gateway-holds). |
| 502 | No configured contract matches, and the pool could not be read on-chain on one of them. |

The gateway makes all checks that need no chain read before it reads the
pool. Thus a capability that cannot register costs the operator's RPC
nothing.

`GET /_capability` lists the capabilities in the order of registration. Each
entry has `cap`, `expiry`, `pool`, `signer` and `spent`. A scoped entry also
has `hosts`, and an entry with a size limit has that limit. The list holds
no capability that the chain showed cannot pay, so each has `spent` false.
An operator registers the next capability before the current one runs low,
and the gateway does not stop.

These routes need no credential. Nothing they do spends money without a
pool owner's signature. An operator who wants authentication puts a proxy
in front of the gateway. `GET /_capability` and [`/_status`](#state) carry
public data: pools, caps, expiries and the spend of each key.

### Order of payment

The gateway pays each pull with the first capability in its order that can
pay. The order starts as the order of registration, after the
[scope](#scope) rule. A capability can pay when it is outside the expiry
margin of the nodes ([ADR 003 § Revocation](003-payments.md#revocation)),
and when its [size limits](#size-limits) let it pay for the request.

When a pull fails, the gateway reads the chain, at most once per
30 seconds for each capability. It drops a capability that the chain shows
cannot pay. When the chain shows that a pool holds too little for any
capability, the gateway drops all the capabilities of that pool.

A node counts vouchers that the chain does not show yet, so the chain does
not explain every funding stop. In that case the gateway keeps the
capability, and the capability goes to the back of the order:

- It pays after each capability that had no funding stop, scoped or not.
- It pays after each capability that stopped before it. Thus the
  capabilities at the back take turns.
- It gets its place back when a pull that it pays for ends whole. The pull
  must start after the funding stop. A response from the cache, a size lookup
  and a pull that costs nothing do not give it its place back. One exception
  applies: pulls that run at the same time on one capability share one count
  of paid bytes, so a free pull can count what another pull paid.

A funding stop before the first byte costs the client a retry inside the
same request. The next request starts with another capability.

Each host has its own order: each custom host, each `<ns>.<host>`, and the
bare host when it serves a namespace. A payment on one host thus changes
nothing on another host. All other requests share one order: the bare
host's `/<hash>`, the site hosts, and the other content that a page on a
host reads under `/_decdn/`. A loopback gateway has one order for all
requests. A capability that is at the back on 16 hosts and stops for funding
on one more goes to the back on every host. It gets its place back on all of
them when a later pull on any host ends whole and is paid with it.

The gateway does not try a capability at the back again while another
capability pays. Thus a publisher who adds USDC to a pool after a funding
stop can see the gateway pay with another capability first.

### What a gateway holds

Anyone can send `PUT /_capability`, so a capability registers only when money
stands behind it. Its pool must then have 0.10 USDC left for it and for each
one that the gateway holds from the pool, above 1 USDC. Nodes keep 1 USDC of
a pool unspent by default, so a pool at that level pays no such node. The
balance is the deposit less the amount redeemed, and zero when the pool is
not open. The gateway answers 422 when the balance is too small, and the text
names the balance, the necessary balance, and the missing amount.

| Left in the pool | Capabilities that can register |
|------------------|--------------------------------|
| Below 1.10 USDC | 0 |
| 1.10 USDC | 1 |
| 2.00 USDC | 10 |
| 11.00 USDC | 100 |

The gateway reads each pool that it holds a capability from again every 10
minutes, one time for all capabilities of the pool. Each payment contract has
its own interval, so a slow RPC of one contract delays no check of another. The
gateway drops all capabilities
of a pool that is not open or that has less than 1.10 USDC left. A failed
read drops nothing. A closed pool gives its USDC back only after the
[grace window](003-payments.md#redemption-and-close), which each deployment
sets above 24 hours. Thus the gateway drops the capabilities before the same
USDC can fund another pool.

The balance bounds how many capabilities can register. It does not bound how
many the gateway holds: after the registration, the pool must only stay open
with 1.10 USDC left. There is no limit that all funders share, so no party
fills one and keeps others out. The terms of one capability name at most 16
hosts.

- The rule applies on a loopback gateway too. `decdn get --capability`
  registers nothing and has no such rule.
- A renewal needs a place of its own until the old capability expires. After
  a gateway restart, no old capability takes a place. A small pool whose
  funding command restarts often can thus get a 422 until an old capability
  expires.
- A pool that pays for content keeps all its capabilities while it has 1.10
  USDC left. The gateway does not drop some of them as the balance falls.
- USDC that a node redeems leaves the pool at once, with no grace window. The
  gateway sees the lower balance at its next check, up to 10 minutes later.
- An RPC backend that lags behind a top-up can show the old balance. When that
  balance is below 1.10 USDC, the gateway drops the capabilities of the pool.
  The funder must then register a new capability.
- After a failed pull, the gateway reads the pool at once, and at most one
  time in 30 seconds for each capability.

### Funding from outside

The keys and the capabilities live in memory only. A restart drops all of
them. `decdn pool assign --gateway <URL>` funds a gateway from outside: it
reads the pending key, signs a capability and its terms, and registers both.
With `--watch` it keeps running, and it registers a new capability when one
of these is true:

- The gateway holds no capability that this process registered, as after a
  restart.
- The amount left under the caps of those that it holds is below
  `--low-water-micro-usdc`. The spend comes from [`/_status`](#state).
- Each one that it holds nears its expiry.

One process funds one gateway under one set of terms. It signs with the key
of the pool's owner or of an issuer, so the owner's key can stay offline.

The command signs for the key that the gateway names, so that answer must
come from the correct host. The URL is `https`, and the command verifies the
certificate. It accepts plain `http` for a loopback IP address only. It
refuses a redirect.

A compromised gateway passes each of these checks. It can spend a
capability, report that it holds none, and get the next one. **Thus under
`--watch` a compromised gateway can take the whole pool, not one cap.** An
operator uses one pool for each gateway, with only the balance that the
operator accepts to lose there. `--metrics-listen` serves
`decdn_gateway_keeper_registrations_total` with a `reason` label: `missing`,
`low_water` or `expiry`. It counts each capability that the command sends,
also when the gateway answers with an error, because the gateway can spend
that capability. A compromised gateway and a restart loop both show as a
high rate.

A pool that cannot pay also shows as a high rate of `missing`. The gateway
answers 422 when the pool is closing, when it
[holds too little](#what-a-gateway-holds), or when the issuer is revoked. The
command then logs an error and tries again at each check, and
`decdn_gateway_keeper_failures_total` rises at the same rate. A compromised
gateway can send the same answer. Thus an operator reads the state of the
pool on-chain to tell the two apart.

### Scope

A publisher can fund a shared public gateway for its own hosts only. The
terms of a capability state its scope and its size limits. They are an
EIP-712 record:

```text
CapabilityTerms(bytes32 capability,bool anyHost,string[] hosts,uint64[] maxBlobMb,uint64[] challengeAboveMb)
```

`capability` is the EIP-712 signing hash of the capability
([ADR 003](003-payments.md#capability-delegation)): the digest that the capability's own signature
is over. `anyHost` is true, with no `hosts`, for a capability that pays for any
content. Otherwise the terms name 1 to 16 hosts. Each host is a lowercase DNS
name, with no port and no wildcard: a [custom host](#custom-hosts) such as
`www.example.com`, or a namespace host such as `54.decdn.link`. Each size
limit is an array of one value, or an empty array when the terms set none.

The domain is `decdn-capability-terms`, version `1`, with the payment chain
id and the `PaymentPool` address of the capability's pool as
`verifyingContract`. The signing hash covers the key, the pool, the cap and the
expiry of the capability, so the terms do not move to another capability, also
not to one for the same key and pool. The signature must recover the key that
signed the capability: the pool's on-chain owner, or an issuer.
`PUT /_capability` carries the terms as JSON, and an absent field is an
absent limit:

```json
{"hosts": ["www.example.com"], "max_blob_mb": 64, "challenge_above_mb": 0, "signature": "0x…"}
```

`"hosts": "any"` is the form for any content. It needs a signature too. Each
node that a capability pays can read its token. The signature makes sure
that a token registers on a gateway only under the terms that its signer
chose.

On a public gateway, a scoped capability pays only for a request on a host
in its scope, and only on a host whose content one party chose:

- A custom host serves what its domain's owner names in DNS: a namespace,
  and a [routes root](#routes).
- `<ns>.<host>`, and the bare host of a gateway that serves `<ns>` there
  ([Hosts](#hosts)), serve the bundle that the namespace's
  [pointer](#namespace-pointer) names. The namespace's owner signs the
  pointer.

Thus another client can make the capability pay only for what that party
chose to serve on that host. The bare host's `/<hash>` and the site hosts
serve any hash that a request names, so a scoped capability never pays
there. A `Host` header that a client forges changes nothing: the gateway
serves the host's chosen content whoever asks.

For a request on a host, the gateway pays with a capability scoped to that
host first, and then with an `"any"` capability. For every other request, it
pays with an `"any"` capability. A capability at the
[back of the order](#order-of-payment) pays after all of these.

A loopback gateway ignores the scope and pays with every capability. The
user who reaches a loopback gateway holds its capabilities and can spend them
through any client, so a scope there limits nothing.

The scope controls which hosts a capability pays for. It does not control
which website asks. An `Origin` header proves nothing outside a browser, so
a public gateway stays readable by every origin.

### Size limits

The pool owner pays for what a capability pulls, so the
[terms](#scope) set what sizes it pays for. Two optional fields of the terms
set the limits, in MiB:

- **`max_blob_mb`.** The capability pays for no object larger than this.
  The value is 1 or more.
- **`challenge_above_mb`.** The capability pays for an object larger than
  this only for a client with a [clearance](#challenge). The value 0 makes
  every cache miss need a clearance. Without the field, the capability
  takes the gateway's `--challenge-above-mb`, which is 1 by default.

The size is the size of the whole object: the size that the manifest
declares for an entry, and the proven size for a raw blob, a manifest, or an
entry whose manifest declares none. A `Range` does not change it. Thus a
client cannot pull a large object in small ranges with no clearance. A size
that is not known yet costs one size lookup, which pays for one chunk group
at most ([Payment](#payment)). The gateway learns a size only when a limit
applies to the request.

A loopback gateway has no challenge, so there only `max_blob_mb` applies.

The gateway tries the capabilities in their order, as for a funding stop.
When a capability's limits refuse a request, the next capability takes it.
When no capability can pay because of a limit, the request gets the
challenge if a clearance lets a capability pay, and 413 if not. A request
that the cache answers spends no capability, so no limit applies to it.

With the default threshold, each request with no clearance costs at most
1 MiB. Thus 100,000 requests for different hashes cost about 100 GB of
transfer. At the default node rate this is about 1 USDC. At the default price
limit of the gateway ([ADR 005 § Rate self-enforcement](005-protocol.md#rate-self-enforcement))
it is at most about 2 USDC.

A capability's cap bounds its spend. When the cap is spent, every request
that the capability pays for fails until the publisher registers a new one.
A publisher therefore puts large files on a host of their own, funded by a
capability scoped to that host. A crawl that spends the large-file capability
then leaves the site's pages and small files served.

## Hosts

The gateway serves one public origin, `--public-url`, behind a proxy that
terminates TLS. A request names what it wants by its `Host`:

| Host | Serves |
|------|--------|
| `<host>` | `GET /<hash>[/<path>][?ns=<id>]`: a blob streams; a bundle or an entry redirects to its site. |
| `<hash32>.<host>` | The bundle whose manifest hash is `<hash32>` (lowercase unpadded base32), as a website: `/` is its `index.html` or a listing, `/<path>` an entry ([Site paths](#site-paths)). |
| `<ns>-<hash32>.<host>` | The same site, with the namespace routing hint `<ns>`. The hint has at most 10 digits, so the label fits the 63-character DNS limit. |
| `<ns>.<host>` | The bundle the namespace's [pointer](#namespace-pointer) names, as a website. Without a pointer the answer is 404. |
| A [custom host](#custom-hosts) | The namespace that its DNS record names, as `<ns>.<host>` serves it. A custom host whose record names a routes root serves the namespace's [routes](#routed-hosts) first. |

Every other `Host` is refused. The gateway's own listen address reaches the
bare host, for a health check. Each site host and each namespace host is one
label under `<host>`. Thus one certificate for `<host>` and `*.<host>` covers
every host in the gateway's own domain. A request that redirects to a site
with a `?ns=` hint of more than 10 digits gets 400. A `Host` with such a hint
is refused.

A publisher can run a gateway on its own hostname and keep its paths.
`--namespace <ns>` makes the bare host serve namespace `<ns>` as
`<ns>.<host>` serves it: the bundle its pointer names, as a website. A path
on the bare host is a path inside that bundle. Thus a publisher bundles the
folder that was its old URL root, and every old link stays valid. The bare
host then answers no raw `/<hash>`. The other host forms do not change. A
gateway serves one namespace on its bare host. The pointer `url` for `<ns>`
names the bare origin.

A site is a separate browser origin. It is a separate site, with its own
cookies, only when `<host>` is a public suffix. The operator registers the
host on the Public Suffix List.

The API (`/_delegate`, `/_capability`, `/_pointer`, [`/_host`](#custom-hosts)
and [`/_status`](#state)) answers on the bare host only, also with
`--namespace`. On a namespace host or a custom host, an API path is a path
inside the bundle. On every other host it answers 404. The
[challenge](#challenge) routes answer on every host. The browser's
`Sec-Fetch-*` headers decide nothing: the gateway pays. A `/_decdn/` request
with no `Sec-Fetch-Mode` is a navigation.

### Site paths

A site host, a namespace host and a custom host serve a bundle as a website.
For `GET` and `HEAD` of `/<path>`, the gateway reads the bundle's entries in
this order and gives the first answer that applies:

1. **Entry.** The entry `<path>` is served.
2. **Directory.** When `<path>/index.html` is an entry, the answer is a
   redirect to `<path>/`, with the query kept. A path that ends in `/`
   serves the entry `<path>index.html`.
3. **Page.** The entry `<path>.html` is served with status 200 at the
   requested URL, with no redirect. This rule applies only when `<path>`
   does not end in `/` and its last segment contains no `.`.
4. **Not-found page.** The root entry `404.html` is served with status 404
   and `Content-Type: text/html`. A `Range` header does not apply.
5. **Not found.** The answer is 404 with a text body.

The order is fixed. Thus every gateway gives the same answer for the same
bundle. `/` is the bundle's `index.html`, or a listing when the bundle has
none.

- A bundle that holds `about.html` serves it at `/about` and at
  `/about.html`.
- A bundle that holds `about/index.html` and `about.html` redirects `/about`
  to `/about/`.
- `/a.b` does not read `a.b.html`.
- Only the root `404.html` is read. A nested `docs/404.html` is an ordinary
  page.
- The gateway reads no other spelling: not `.htm`, not `index.htm`, not a
  page for a single-page app, not a redirect file and not a header file.
- [Size limits](#size-limits), the [challenge](#challenge) and the cache
  apply to the entry that a rule resolves to, as they do for rule 1.
- `HEAD` resolves a path as `GET` does. Thus `HEAD /about` and
  `HEAD /about.html` give the same `ETag`.
- A page's own request under `/_decdn/<hash>/<path>` resolves `<path>` in
  the same order.
- The bare host reads `/<hash>/<path>` as the literal entry `<path>`. These
  rules are website behavior.

### Custom hosts

A publisher serves its site on its own domain from a shared public gateway.
The domain names its namespace in DNS:

```text
www.example.com         CNAME  gateway.example.net
_decdn.www.example.com  TXT    "ns=54"
```

A domain apex cannot be a `CNAME`. It uses the provider's `ALIAS` record or
an address record. The `TXT` record is the same.

A `Host` that is not in the gateway's own domain is a custom host. The
gateway reads the `TXT` records at `_decdn.<host>`. When they name one
namespace, the gateway serves that namespace on the host as `<ns>.<host>`
serves it: the bundle its pointer names, at the root. The [challenge](#challenge)
and the clearance cookie apply per host, as on every host. Otherwise the
request gets 403, as an unknown `Host`. It gets 429 when the lookup budget
is spent.

Each party proves what it controls. The domain's owner states the namespace
and the routes root, in DNS. The namespace's owner states the bundle, with
the pointer. The pool owner states the hosts that its capability pays for,
in its [scope](#scope). A new domain or a new release needs no operator
action and no restart. A pointer
cannot name a hostname, because any namespace owner could then claim a
hostname that resolves to the gateway.

- **Record.** Each `ns=<id>` record names a canonical decimal id. Records
  that name two different ids name none. The gateway ignores other records.
  A record can also name `routes=<https URL>`, after the id. The host is
  then a [routed host](#routed-hosts) for a live bucket: a path's
  route answers it, and the namespace's pointer answers a path that has no
  route.
- **Cache.** The gateway keeps an answer that names a namespace for 5
  minutes. It keeps an answer that names none for 1 minute. The cache holds at
  most 4096 answers. This number includes the expired answers.
- **Known hosts.** A known host is a host whose cached answer names a
  namespace, and is fresh or expired less than 5 minutes ago. The first
  request after the expiry refreshes the answer, and waits for it. One refresh
  runs at a time for each host. Other requests get the expired answer.
- **Changed records.** A changed or removed record takes effect at the first
  refresh after the expiry. When DNS gives no answer, the gateway serves the
  expired answer, and tries again after 1 minute. When the refresh budget is
  spent, the gateway serves the expired answer, and tries again in the next
  minute. It serves an expired answer for at most 5 minutes. Thus the gateway
  stops serving an old answer at most 10 minutes after it read the answer. The
  host is then an unknown name. The new record takes effect at the next lookup
  that reads it. The TTL of the record adds to this time, because a DNS
  resolver can keep the old record until the TTL ends.
- **Unknown names.** Every other name is an unknown name. The gateway refuses
  an unknown name for 1 minute when its record names no namespace, when it has
  no record, or when DNS gives no answer. A request on the name gets 403, and
  `/_host` answers 404.
- **Funded names.** A name that the [terms](#scope) of a held capability
  name is a funded name. Its lookups and its refreshes take from no budget,
  so it never gets a 429, and strangers cannot keep it from its first lookup.
  One lookup or refresh of a funded name runs at a time, and requests that arrive
  together wait for the same one. The gateway keeps each answer as it keeps
  any other, so a funded name costs at most one lookup per minute. A name
  becomes a funded name only with USDC behind it: a capability names at most
  16 hosts, and its pool must have 0.10 USDC left for it when it registers.
  After that, the pool must only stay open with 1.10 USDC left
  ([What a gateway holds](#what-a-gateway-holds)). The gateway must also hold
  the capability for 1 minute more. In the last minute before the gateway drops
  an expiring capability, its hosts use the budgets. Thus capabilities with a
  short life give no more lookups without a budget than capabilities with a
  long life. A host that only an
  `"any"` capability pays for is not a funded name, because nothing signed
  tells it from a made-up name.
- **Budget.** The gateway makes at most 60 lookups per minute for other
  unknown names, and at most 60 refreshes per minute for other known hosts.
  `Host` values and `/_host` queries for unknown names cannot spend the
  refreshes. Such an unknown name past the budget gets 429 with
  `Retry-After`. A known host does not. Thus a flood of made-up `Host` values
  gives the resolver a bounded load, and takes no refresh from a known host.
- **Limits of the refresh budget.** All known hosts that are not funded
  names share the refresh budget. A party that controls many names with valid
  records can spend it. A known host becomes an unknown name when a refresh
  finds no namespace. It also does so when no refresh gets an answer from DNS
  in the 5 minutes after the expiry. This includes a host that gets no
  request in that time.
- **Payment.** A capability scoped to the host pays for every request on
  it: a path's [route](#routes), or the bundle that the namespace's pointer
  names. The namespace is a routing hint for the pull. It authorizes
  nothing, so a domain can name any namespace, and the capabilities scoped
  to that domain pay for what it serves. Thus several domains can serve one
  namespace, each on its own gateways and funded by its own capabilities:
  one domain for each region, or a mirror that another party runs.
- **Certificates.** The proxy terminates TLS for a custom host, with a
  certificate that it requests on demand. Before it requests one, it asks the
  gateway `GET /_host?domain=<name>` on the bare host. The answer is 200 with
  `{"host", "namespace"}` when the name's record names a namespace. The answer
  is 404 when the record names none, or when the name is in the gateway's own
  domain. The answer is 429 when the name is an unknown name and the lookups
  for unknown names are spent. Thus the proxy requests certificates only for
  hostnames whose owners named a namespace.

`--namespace <ns>` keeps its meaning for the gateway's own bare host. A
loopback gateway has no custom hosts.

## Payment

Each pull pays with the first [capability](#capabilities) that can pay. A
pull keeps a small read-ahead, so a client that drops a response leaves
little paid and not delivered.

`--max-blob-mb` bounds the size of a blob that one pull fetches. A public
gateway sets it to 10 when the flag is absent: an anonymous client asks, and
the gateway's capabilities pay. A loopback gateway and `decdn get` set it to
1048576 (1 TiB). An operator sets the flag to serve larger blobs. The flag
bounds every pull of the gateway. A capability's
[`max_blob_mb`](#size-limits) bounds only the objects that it pays for.

An entry's pull is capped at the size its manifest declares. A manifest
cannot make the gateway pay for more than it says. An entry whose pull, by
that size, passes `--max-blob-mb` answers 413 before any pull of the entry.

A raw blob has no manifest. The gateway caps its pull at its verified size
([ADR 005 § Bounded byte ranges](005-protocol.md#bounded-byte-ranges)).
Before it answers a raw blob of unknown size, the gateway resolves the
holders and takes the first size that one of them proves. That lookup pays
for one chunk group at most. A response whose pull passes `--max-blob-mb`
answers 413 before any pull. A fault before any holder proves a size ends
the request as it ends a pull.

A blob that is not a manifest never becomes one, so the gateway remembers
such hashes and answers a repeat bundle request with 404 and no pull.

The gateway keeps what its pulls deliver in a cache of verified chunk groups
([ADR 040](040-cache-policy.md#adr-040-pluggable-cache-admission-and-eviction-policies)).
A request whose bytes the cache holds at the proven size is a hit. A hit
starts no pull and spends no capability, so a gateway serves a hit when no
capability can pay.

The gateway runs a bounded number of pulls at once, with a bounded queue. A
request past the queue, or a manifest pull past the manifest buffer budget,
gets 429 with `Retry-After`. A pull has no overall deadline. It gives up
after `--give-up-after-secs` with no verified byte, or when its response
does not read for that time. A public gateway sees its proxy, not the
client, so a limit per client belongs on the proxy.

`--min-throughput-bps` sets the speed target of each pull, in bytes of
content per second. When only one node still delivers, its last 30 s were below
it, and another one can take over, the rest of the blob moves to that one
([ADR 039 § Slow sources](039-multi-source-parallel-fetch.md#slow-sources)).
The gateway judges each pull alone, although its pulls share one link. It has
no default.

A blob that no node holds ends its pull in the first discovery round. The
pull ends when every node that answers refuses with a signed `NotFound`. A
node sends `NotFound` only when it does not hold the blob and its own
upstream lookup finds no provider
([ADR 005](005-protocol.md#adr-005-wire-protocol)). The answer is 404, and
the pull frees its slot at once. A discovery that fails ends the pull with
its failure, and so does a round in which no node within the price limit is
a source: each one declined, gave no answer or gave one that did not verify.
When a node above the limit can have the blob, that failure is the price
error. The answer is 502, and the log has the lowest price and the limit.
The gateway does not look a second time, as a client does
([ADR 039 § Failure handling](039-multi-source-parallel-fetch.md#failure-handling-reassign-only-tail)).
A request that names a namespace asks the namespace's origins once before
each of these ends
([ADR 012 § Origin fallback](012-client.md#origin-fallback)). An origin
above the limit that can have the blob also makes the failure the price
error. A round does not end the pull when a node within the limit holds the
blob or answers `Unfunded`. A `NotFound` within the limit also keeps the
pull when another node declined, or is above the limit and can have the
blob, because a node in that round can hold the blob. The gateway keeps the
hash and the namespace of a missing blob for 30 seconds, up to 1024 entries,
oldest first out. A repeat request in that time answers 404 and starts no
pull. A cache hit is served before this check.

The answers:

| Status | When | Carries |
|--------|------|---------|
| 403 | On a public gateway, only a client with a [clearance](#challenge) can make a capability pay for the request. | For a browser's navigation, the interstitial page. Otherwise `Link: <decdn:…>; rel="alternate"` and JSON `{"error", "uri"}`. Both carry `Cache-Control: no-store`. |
| 404 | No node holds the blob. | A text body. |
| 413 | The pull passes `--max-blob-mb`, or the object passes the `max_blob_mb` of each capability that could pay. | A text body. |
| 451 | A regional notice list that the gateway follows names the blob (see [Notice lists](#notice-lists)). | A text body. |
| 503 | No capability that the gateway holds can pay, and the cache does not hold the response. | `Retry-After: 60`, `Link: <decdn:…>; rel="alternate"`, JSON `{"error", "uri", "retry_after_secs"}` |
| 502 | The upstream pull failed. | A bare body. The detail is in the log. |
| 429 | The pull queue is full, or the manifest buffer budget is spent. | `Retry-After`, a text body. |

A paying client continues from the `decdn:` URI on its own. A loopback
gateway answers 402 with a text body when no capability can pay.

## Challenge

A cache miss on a public gateway takes a pull slot, a network search and
the money of a capability. A public gateway therefore pulls a large object
only for a client with a clearance. Each capability sets the size above
which a pull needs a clearance ([Size limits](#size-limits)).
`--challenge-above-mb` sets it for a capability that does not, and is 1 by
default. A request that the cache answers needs no clearance. A loopback
gateway has no challenge.

Thus a page or an image that is under the threshold loads with no
clearance. A page on another site embeds it, a search engine indexes
it, and a browser with JavaScript off shows it.

- **Browser.** A navigation with no clearance gets an interstitial page. The
  page runs the [ALTCHA](https://altcha.org) widget, which solves a
  PBKDF2/SHA-256 proof of work. It posts the solution to `/_challenge` on the
  same host. The gateway checks it and sets a clearance cookie. The page then
  reloads.
- **Other clients.** A subresource, `curl` or a read from another origin
  gets 403 with the `decdn:` URI (see [Payment](#payment)). A paying client
  continues on its own.

The routes answer on every host of the gateway, so each site solves on its
own origin:

| Route | Answer |
|-------|--------|
| `GET /_challenge` | A new challenge, signed with the gateway's HMAC key. It expires after 10 minutes. |
| `POST /_challenge` | The body is the widget's base64 payload. 204 with the cookie, 400 for a body that is not a payload, 403 for an expired, foreign, wrong or reused solution, 503 with `Retry-After` when the store of solved challenges is full. |
| `GET /_challenge/altcha.js` | The widget (`altcha` 3.9.0), from the binary. |

A bundle entry at one of these paths is not served on a public gateway.

- **Work.** Each attempt is `--challenge-cost` PBKDF2 iterations (1000 by
  default). A solution needs `--challenge-difficulty` leading hex zeros in
  its derived key (3 by default), so a browser makes 16 to that power
  attempts on average. With the defaults, a browser with eight workers on a
  recent laptop solves in about 0.35 s on average. The gateway checks one
  solution with one derivation, about 0.3 ms.
- **Clearance.** The cookie is `decdn_clearance`, `HttpOnly`,
  `SameSite=Lax`, and `Secure` on an HTTPS origin. It lasts 24 hours and
  holds for its host only. It carries its expiry and a keyed BLAKE3 signature
  over the host and the expiry, so the gateway checks it with no store.
- **Replay.** The gateway keeps each solved challenge until it expires, up
  to 65536 entries. A solved challenge earns one clearance.
- **Keys.** The gateway makes both keys at start and keeps them in memory, as
  it keeps its delegate keys. A restart makes every client solve again.
- **Widget.** The page loads nothing from another origin. The widget's
  behavioural signal collector is off.

The challenge prices a large cache miss. It does not tell a person from a
program: a headless browser solves it as a visitor does, and the cache makes
that traffic cheap. Above the threshold, a browser with JavaScript off, a
crawler, and a page on another site get the 403 for content that the cache
does not hold. The clearance cookie is `SameSite=Lax`, so a page on another
site cannot embed a large object that the cache does not hold.

A listing that the gateway writes for a bundle with no `index.html` marks
each link `rel="nofollow"`. Thus a crawler that obeys it does not follow the
listing to the bundle's files.

## Namespace pointer

A namespace id is stable. A bundle hash changes with each publish. The
pointer is the record that makes `<ns>.<host>` name the current bundle. A
publisher has one URL to give out.
[ADR 002](002-content-addressing.md#adr-002-content-addressing) puts a
mutable name above the protocol. The pointer is gateway-local: nodes, the
wire and the contracts never see it.

The pointer is an EIP-712 record:

```text
Pointer(uint256 namespaceId,bytes32 root,uint64 seq)
```

The domain is `decdn-pointer`, version `1`, with the governance chain id and the
`PublisherRegistry` address as `verifyingContract`. A pointer signed for one
deployment means nothing on another: namespace ids repeat across chains and
redeploys. `root` is the bundle's manifest hash. `seq` orders the pointers
of one signer: the gateway takes a pointer only above every `seq` it has
stored from that signer, so a replayed or reordered pointer changes nothing,
and a namespace that comes back to a former owner cannot be rolled back to a
pointer they signed before.

`PUT /_pointer` on the bare host takes a JSON body
`{"namespace", "root", "seq", "signature"}`. The gateway answers:

| Status | When |
|--------|------|
| 201 | The pointer is stored. The body names `namespace`, `root`, `seq` and the namespace's `url`. |
| 409 | The gateway stored a pointer from this signer at or above this `seq`. The body gives that `seq`. No chain read. |
| 422 | The body is not the record, or the signature is malformed. |
| 403 | The signature recovers an address that does not own the namespace. |
| 404 | The namespace does not exist on this deployment. On a loopback gateway every `PUT /_pointer` is 404. |
| 429 | The gateway's owner lookups for this minute are spent. `Retry-After` says when. |
| 502 | The owner could not be read on-chain. |

The gateway reads `PublisherRegistry.ownerOf` for each pointer that passes
the `seq` check, from a budget per minute, so a flood of pointers costs the
operator's RPC a bounded amount and does not keep a former signer from
updating.

A `GET` never reads the owner. After a transfer on-chain the gateway serves
the former owner's bundle until the new owner points the namespace, on each
gateway separately. The new owner's first pointer replaces the held one
whatever the held `seq`. Pointers survive a restart.

## Routes

A bundle manifest holds at most 64 MiB, about 55,000 to 370,000 entries,
and the publisher signs a new one for each change. A live bucket does not
fit it. A live bucket grows all the time and holds millions of small files.
User-uploaded media is the usual case: an application writes each upload to
its bucket, and pages link to the file's URL for years.

A **route** maps one URL path of a custom host to one BLAKE3 hash. The
routes of a host are in a **routes root**: a bucket apart from the origin
root, with one 32-byte object for each path, at the same key as the file.
The routes root holds no file bytes, so the origin root stays private
([ADR 005 § Namespace routing](005-protocol.md#namespace-routing)). The
custom host's DNS record names the routes root:

```text
_decdn.blob.example.com  TXT  "ns=54 routes=https://routes.example.net/blob"
```

The gateway reads the route of a path there and serves the hash that it
names. A lookup is one read by key, and costs the same for one file or for
200 million. Routes, like pointers, are gateway-local: nodes, the wire and
the contracts never see them.

The domain's owner controls the routes root, as it controls the rest of its
DNS. The capabilities [scoped](#scope) to the host pay for the hashes that
its routes name. Thus write access to the routes root spends those
capabilities, up to their caps, on that host. Any party that the domain's
owner trusts can host the routes root: the domain's owner, or a service
that indexes and hosts it for the owner. Its host can change: the owner
copies the objects and changes the DNS record. The gateway keys what it
holds by host and path, not by the routes root's URL. It also holds the
last answer for the [purge object](#route-cache) by host. Thus the owner
copies the purge object too. If the answer changes with the move, that is a
purge.

### Routes root

The routes root is an `https` URL whose host is a DNS name, on the default
port, with no user, query or fragment. A record that names any other URL
names no namespace, so the host serves nothing. The object at
`<routes>/<path>` holds the 32-byte BLAKE3 hash of the file at `path`.
`path` is the URL path with no leading `/`, percent-decoded, as UTF-8. It
obeys the rules of an origin index source path: at most 1024 bytes, no
empty, `.` or `..` segment, no backslash or NUL, no colon in the first
segment, and nothing under `.decdn/`. In the read URL, every byte of a
segment except the RFC 3986 unreserved characters is percent-encoded, so a
`+` reaches an object store as `%2B`, never as a space.

A read is `GET` of one object, with no redirect. The answer is 200 with 32
bytes, or 404 or 403 when the path has no route. Any other answer is a read
fault. A plain object store answers it: an S3, R2 or B2 bucket, or a CDN in
front of one. Its host turns listing off, so a path that nothing links to
stays unknown. With listing off, S3 answers 403 for a missing object, so the
gateway cannot tell a missing route from a refused read. Thus when a
bucket's permissions break, its paths have no route until a read succeeds
again, at most 1 minute after the repair.

The route object can carry a `Cache-Control` header, as object metadata. It
is the publisher's cache setting for the file at the path. The gateway
returns it with the file and rechecks the route by it
([Cache-Control](#cache-control), [Route cache](#route-cache)). The gateway
holds a value of at most 256 bytes of ASCII. It ignores a longer value or
one with other bytes, and serves the route as one with no header.

A CDN in front of the routes root obeys the same header, and can hold an old
route for its full lifetime. A publisher with such a CDN sets a short
`s-maxage` next to a long `max-age`. The CDN and the gateway then follow the
`s-maxage`, and browsers follow the `max-age`.

The object at `<routes>/.decdn/purge` is the **purge object**. No route path
is under `.decdn/`, so the key is no URL of the host. The publisher writes a
new value there, after its route changes, to make gateways recheck every
route of the root ([Route cache](#route-cache)). The value is any 0 to 256
bytes, such as the time or a release name. The object is optional. Any object
store tool writes it:

```bash
date +%s | aws s3 cp --cache-control no-store - s3://example-routes/blob/.decdn/purge
```

The purge object needs no signature. A false purge causes only rechecks, and
the recheck budget bounds them. `decdn origin routes` never writes or deletes
an object under `.decdn/` in the routes root.

### Route indexing

`decdn origin routes <routes root>` writes routes. It writes only to the
routes root, so whoever writes the routes needs no write access to the
origin root.

- **`--from <origin root>`** reads the origin root's listing and its `.meta`
  index ([ADR 038 § Size proof](038-bao-verified-range-streaming.md#size-proof)),
  and writes nothing there. Each file that the index lists at its current
  version gets the route of its hash. A route is written only when it is
  missing, names another hash or has another `Cache-Control` than the run
  sets. A route whose file is gone is deleted. A file changed since the
  index ran keeps its route, with a warning, until `decdn origin index` runs
  again.
- **`PATH=HASH` pairs** write those routes and read nothing. An uploader
  runs it for each new file, so a file has a route a few seconds after its
  upload, at a cost that does not grow with the host.

Two flags set the `Cache-Control` of the routes that a run writes. They need
a routes root in a bucket, because a file in a directory holds no header.

- **`--cache-control <value>`** sets one value on every route of the run. An
  empty value removes the header.
- **`--copy-cache-control`** gives each route the header of its file in the
  origin root. It works only with `--from`, and the origin root is a bucket.
  It sends one `HEAD` for each indexed file on every run, because a bucket
  listing does not include the header.

With neither flag, `--from` keeps the header that a route has, and a pair
writes its route with none. The `ETag` of an object does not change with its
header, so a listing does not show a header that differs. A `--from` run
reads each existing route once to compare its hash. The same answer carries
the header, so the comparison adds no read.

An indexer can also write routes from its own pipeline: a route is a plain
32-byte object.

### Routed hosts

A custom host whose DNS record names a routes root is a routed host. On a
routed host, every path except the [challenge](#challenge) routes is looked
up as a route first. The gateway:

1. Finds the route of the path in its route cache, or reads it from the
   routes root.
2. Checks the hash against its [notice lists](#notice-lists), and answers
   451 for a listed hash.
3. Serves the hash as it serves a raw blob: from its cache, or by a pull in
   the host's namespace, capped at the blob's proven size
   ([ADR 005 § Bounded byte ranges](005-protocol.md#bounded-byte-ranges)).
   The proven size is the object size for the gateway's size limits and
   its challenge, and `HEAD` answers from it.

The entry is named by its path, so its type comes from the path's
extension. The root, a directory path that ends in `/`, a path under
`/_decdn/`, and a path with no route fall through to the namespace's
pointer, as on any custom host. The gateway's own host forms serve no
routes.

### Route cache

The gateway holds at most 100,000 routes and 4,096 missing paths in memory,
by host and path. Each list drops its oldest entry first, so made-up paths
never push a route out. A restart drops them.

- **Recheck.** On a request, the gateway reads a held route again when its
  recheck time has passed, before it serves. The new hash and header replace
  the held ones. The recheck time is the `s-maxage` of the route's
  `Cache-Control`, else its `max-age`. It is never less than 30 seconds or
  more than 5 minutes, so a long lifetime for browsers does not delay a
  removal. A `no-cache` or a `no-store` counts as a lifetime of 0, also next
  to an age, so the recheck time is 30 seconds. With no header, or a header
  with none of these values, it is 5 minutes.
- **Removed.** A 404 or 403 replaces the held route, and the path falls
  through.
- **Read fault.** A read fault keeps the held route, and the next request
  after 1 minute tries again. With no held route, the path answers 502.
- **Missing.** The gateway keeps a 404 or 403 for 1 minute.
- **Budgets.** Each host has two budgets, and neither can spend the other.
  In one minute, the gateway makes at most 6,000 reads of paths with no held
  route, and at most 6,000 rechecks of held routes. Past the first budget, a
  path gets 429 with `Retry-After`. Past the second, the gateway serves the
  held route without a recheck. Thus a flood of made-up paths sends a routes
  root a bounded load. It does not delay a recheck, and other hosts keep
  their reads.
- **Maximum age.** The gateway serves a held route for at most 1 hour after
  the routes root last answered for its path. After that, each request tries
  the read again. The path answers 429 with `Retry-After` when the recheck
  budget is spent, and 502 on a read fault.
- **Purge.** A request that looks up a route starts a read of the host's
  [purge object](#routes-root) when the last one started 30 or more seconds
  ago. The read runs in the background, one at a time for each host, and no
  request waits for it. These reads are outside the two budgets. An answer is
  a value, or no object. A 404 and a 403 both mean no object, [as for a
  route](#routes-root). The first answer for a host is a purge, and so is
  each answer that differs from the last one. Thus the first value that a
  publisher writes is never lost, also after read faults. The first answer
  costs one recheck of each route that the gateway read before it. These
  routes are few, unless earlier purge reads failed. A read fault, which
  includes a value longer than 256 bytes, keeps the last answer.
  - A purge makes every route that the gateway holds for the host due for a
    recheck. A route read that started before the gateway saw the purge is
    due too. It does not replace the answer of a read that started after the
    purge. A path held as missing keeps its 1 minute.
  - When a bucket's permissions break, a purge object that holds a value
    changes to a 403. That is a purge, so the held routes are due after the
    next purge read, and each path has no route from its recheck. With no
    purge object, each route keeps its own recheck time.
  - A purge drops no route and no cached file. Its rechecks stay inside the
    recheck budget. Until its recheck, a route stays in use, and its maximum
    age still counts from the last answer of the routes root.
  - The gateway watches the purge objects of at most 4,096 hosts. A full
    list drops the host whose last purge read is the oldest. When that host
    comes back, all its held routes are due, so no purge is lost.
- **Addresses.** The gateway connects only to a global address of the
  routes root: never a loopback, private, link-local or other
  special-purpose address.

Thus a change or a removal in the routes root reaches a gateway within
5 minutes, while the gateway can read the routes root and the host is inside
its recheck budget. The budget covers about 30,000 busy paths of a host on
one gateway at a recheck time of 5 minutes, and about 3,000 at 30 seconds.
In every other case, the gateway stops serving the old route within 1 hour.
A CDN in front of the routes root adds the time for which it holds a route.

A gateway sees a purge within about 30 seconds while the host gets requests:
30 seconds between reads, and at most 3 seconds for the read. Each read that
fails adds about 30 seconds. On a host with no requests, the first request
starts the read, and the requests after the read see the purge. Four limits
apply:

- A purge covers every host that shares the routes root. It does not cover
  the paths that the namespace's pointer serves.
- A purge of a host with many busy paths is gradual. At 6,000 rechecks a
  minute, 30,000 busy paths take about 5 minutes.
- A CDN in front of the routes root can delay a purge. It can hold the old
  purge object, and it can answer the rechecks with old routes. The publisher
  sets `Cache-Control: no-store` on the purge object, and purges the routes
  at the CDN before it writes the purge object.
- A purge does not reach a file that a browser holds.

The publisher takes a path down by deleting its route. A browser that holds
the file keeps it for the lifetime that its `Cache-Control` states. The
network stops serving the hash within the attestation TTL of the
namespace's origins
([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)),
once the file is gone from the origin root.

## Ranges

A sized answer takes one `Range`: an entry whose manifest declares its size,
or a raw blob whose size a holder proved. The forms
are `bytes=a-b`, `bytes=a-` or `bytes=-n`. The answer is 206 over exactly that window, with
`Content-Range`. The pull pays for the chunk-group-aligned span around the
window ([ADR 038](038-bao-verified-range-streaming.md#adr-038-bao-verified-range-streaming-on-cdnclientv1)). A range past the end
is 416. A range the gateway cannot honour is ignored: several ranges, another
unit, a malformed range, a page rewritten as it streams, a raw blob of
unknown size. A sized answer carries `Accept-Ranges: bytes`, on `HEAD` too. A
BEP 19 webseed is a plain URL with ranges, so it needs nothing more.

`HEAD` on an entry answers from the bundle manifest: the entry's length and
hash, at no pull of the entry. `HEAD` on a raw blob, on the bare host or under
a site's `/_decdn/`, answers from the verified size, at no pull. `HEAD` on a
raw blob of unknown size learns its size first, as its `GET` does, and a
fault ends it with the status that it gives a `GET`. `HEAD` of a bundle or
an entry under a site's `/_decdn/` redirects to the site of that bundle.

## Cache-Control

An answer with content (200 or 206, for `GET`, `HEAD` and a range) carries
the `Cache-Control` of its URL form. A bundle or an entry at a hash path
carries it also on a redirect, and on an error of the fetch:

| URL form | `Cache-Control` |
|----------|-----------------|
| A raw blob: `/<hash>` on the bare host, `/_decdn/<hash>` on every other host | `public, max-age=31536000, immutable` |
| A file that a [site host](#hosts) on a public gateway serves as it is, where the host names the bundle's hash | `public, max-age=31536000, immutable` |
| HTML and CSS on a site host, and the list of a bundle with no `index.html` | None |
| A path of a [routed host](#routed-hosts) that has a route | The route object's own header, unchanged. None when it has none. |
| A path that a namespace's [pointer](#namespace-pointer) serves | None |
| A bundle or an entry at `/<hash>/<path>` or `/_decdn/<hash>/<path>` | `no-store`, also on a redirect and on an error of the fetch |
| Any other path of a site host on a loopback gateway | None |

The hash in the URL fixes the content of the first two forms, so the
publisher sets nothing. A browser that holds such an answer keeps it after a
takedown.

The gateway rewrites the `decdn:` URIs in the HTML and CSS of a site, and it
writes the list of a bundle itself. The hash fixes the source bytes, but not
this output. A browser that kept the output would not get a correction to it.
The parser of one HTML page holds at most 8 MiB. It holds the tag that it
reads and the elements that are still open. A page that needs more ends with an
error. Two examples are an inline image of 8 MiB, and a page that omits the end
tags of more than about 65,000 elements.

The last two forms name a hash, but their answer also depends on who asks. A
page's own request for `/_decdn/<hash>/<path>` gets the bytes, and a
navigation gets a redirect to the bundle's own site. A cache that kept the
bytes would answer the navigation with them, and the page would open on the
origin of the site that loaded it. This is true of a browser, and of a proxy
or a CDN in front of the gateway. Thus no cache keeps an answer of this form.
The bundle's own `404.html` is an answer of this form too.

A loopback gateway asks before a page on another site opens a site. A browser
that kept the page would open it without the question.

Every other error answer, redirect and `404.html` page carries none of these
values. This includes a request that the gateway refuses before it looks for the
content, such as one with a malformed path. A [challenge](#challenge) answer
carries `no-store`, and so does the page on which a loopback gateway asks.

## Cross-origin reads

A public gateway asks for no credentials. It holds no token. Thus every
origin can read it. A page on any origin fetches a blob from `<host>` or an
entry from a site host, and reads the answer.

Every answer carries `Access-Control-Allow-Origin: *`.
`Access-Control-Expose-Headers` names `Content-Length`, `Content-Encoding`,
`Content-Range`, `Accept-Ranges`, `Content-Type`, `Content-Disposition`,
`ETag`, `Retry-After` and `Link`. A page can read `Cache-Control` with no
such entry, because the Fetch standard safelists it. The gateway does not
encode a body. A proxy in front of it can. `Content-Encoding` then tells a page that
`Content-Length` counts the encoded bytes. A page can also read a refusal. A
503 answer names the `decdn:` URI to fetch elsewhere, in its body and in
`Link`.

`OPTIONS` on a known host is a preflight. A preflight pulls nothing. On a
content path the answer is 204, with `Access-Control-Allow-Methods: GET, HEAD`
and `Access-Control-Allow-Headers: range`. On `/_pointer` of the bare host
the answer is 204, with `Access-Control-Allow-Methods: PUT` and
`Access-Control-Allow-Headers: content-type`. Thus a page can sign a pointer
with a wallet and send it. On `/_capability` of the bare host the methods
are `GET, PUT`, and on `/_delegate` and `/_status` the method is `GET`. All
these answers carry `Access-Control-Max-Age: 600`. A preflight on an API
path of a site or namespace host answers 404.

A site page has no `Content-Security-Policy` from the gateway. A web host
serves a site the same way. A site page can read other origins, as a page on
any web host can. A publisher that wants a policy ships it in its pages, as a
`<meta http-equiv="Content-Security-Policy">` element. A site is its own
origin, so a site page reads no other site's storage. The gateway pays only
for `decdn:` content, so a site page that reads another origin spends nothing
of the gateway.

A loopback gateway takes no token. It checks the method and the browser
headers of every request, on every route, after the `Host` check. A
top-level `GET` navigation (`Sec-Fetch-Mode: navigate` and
`Sec-Fetch-Dest: document`) passes from any site, so a link on any page
opens content on the gateway. The gateway refuses every other request that
matches a row:

| Request | Answer |
|---------|--------|
| `Sec-Fetch-Site: cross-site` | 403 `a page on another site may not use the gateway` |
| An `Origin` that is not the bare host or one of its site origins | 403 `a page on another origin may not use the gateway` |
| No `Sec-Fetch-Site`, and an `Origin` or a `User-Agent` that starts `Mozilla/` | 403 `a browser that sends no Sec-Fetch-Site may not use the gateway` |

A client outside a browser (the SDKs, the CLI, `curl`) sends none of these
headers, and the gateway serves it. A browser sends them, and a page script
cannot change them. Thus a page that the user visits can make the gateway
pay only for content that the browser opens as a whole page, and the page
reads no answer. On a site origin, a request from a page also must be the
site's own (`same-origin`), the user's (`none`), or a top-level navigation
that the user lets through (see below). On the bare host, a browser's
navigation (`Sec-Fetch-Mode: navigate`) to a bundle or an entry redirects to
the bundle's site. A loopback gateway sends no CORS headers, so a page on
another origin reads no answer.

A site page spends the gateway's capabilities on the content that it loads.
Thus a loopback gateway shows an interstitial page for a top-level
navigation to a site origin with `Sec-Fetch-Site: cross-site` or
`same-site`. Its Continue link sends a `same-origin` navigation, which no
other page can send, and the page cannot be framed. The consent covers one
navigation, and the gateway records nothing. A public gateway shows no
interstitial.

## Notice lists

The gateway follows the regional notice lists of `ContentBlacklist`, as a
node does
([ADR 011 § Gateways](011-content-takedown.md#gateways)). It follows the
list of its own region (`--region` or `identity.region`) and of each region
in `[content] regions`. It reads the lists from the governance chain, at the
address that `--content-blacklist-address`,
`blockchain.content_blacklist_address` or the known chain gives, every
`blockchain.content_blacklist_poll_interval_sec` (300 by default, at most
300). A public gateway with no region does not start. A loopback gateway with
no region follows no list.

The gateway reads its first snapshot before it serves, and does not start
when it cannot read it. A request for a listed hash answers 451 before any
pull and before any cache read. The gateway checks the requested hash and
the hash of each entry that it serves. A listed manifest thus refuses its
whole bundle, and a listed entry refuses only that entry. Each pass also
evicts each listed blob that the cache holds.

## Metrics

Every gateway counts what it serves. `--metrics-listen <loopback address>`
serves `GET /metrics` (Prometheus text) and [`GET /_status`](#state). The
listener answers only its own loopback names in `Host` and refuses every
other `Host` with 403, so a page that rebinds its name to the loopback
address cannot read `/_status`. The series follow
[Observability and Metrics § Naming Convention](appendix-observability.md#naming-convention).

The gateway logs to stderr at `info` unless the operator sets another level.
Each request that a capability can pay for writes one `info` log line when
its body ends. The line holds the `decdn:` URI, the `Host`, what answered it
(`cache` or `pull`), the status, the bytes delivered, the bytes the pull was
asked for, the signer and pool of the capability that paid, and the outcome:
`complete`, `failed` with the error, `ended by client`, or `refused`. The
client address stays in the proxy's log, which joins this line on time and
path. Pulls under one capability share lanes, so the line gives the bytes a
pull was asked for, not the bytes that its vouchers paid.

## State

`GET /_status` gives the state of the gateway as one JSON document, with no
token. It answers on the gateway's bare host, and on `--metrics-listen` when
the operator sets it. `decdn dashboard`
([Binaries § Dashboard](appendix-binaries.md#dashboard)) reads it.

| Field | Holds |
|-------|-------|
| `mode` | `loopback` or `public`. |
| `version` | The `decdn` version. |
| `started_unix`, `uptime_secs`, `listen` | When the gateway started, and its main listen address. |
| `chain_id`, `payment_pool` | The payment chain id and pool the gateway pays on. |
| `counters` | The [metrics](#metrics) series, each by its name without the `decdn_gateway_` prefix and the `_total` suffix. |
| `active_pulls` | Each pull in flight: blob hash, namespace, byte window, payer (the capability, by its key and pool), age, bytes delivered. |
| `capabilities` | The registered capabilities, in the shape and order of `GET /_capability`. |
| `pointers` | A public gateway's namespace pointers: namespace, root, `seq`, signer. `null` on loopback. |
| `pools` | The buyer-pool store: the lanes of each registered capability's key, with the key's spend and bytes. These include the pulls in flight. |
| `pool_error` | Why `pools` is `null`. The text has its secrets removed. |

Each kind of value has one spelling. An address is EIP-55 checksummed hex, as
`GET /_capability` writes it. A pool id is `0x` hex. A content hash is bare
hex, as a gateway URL carries it.

A key's spend is what it signed for on this gateway. Other signers of the
same pool spend from it too, so the pool can hold less than the cap less the
spend. The capability's `cap` bounds the key's spend over every gateway.

A loopback gateway's `/_status` grants no cross-origin read: its preflight
answers 403. A public gateway's `/_status` is readable by every origin.

## Non-goals

- A name on chain. A namespace pointer is a gateway-local record above the
  protocol ([ADR 002](002-content-addressing.md#adr-002-content-addressing)).
  Two gateways may hold different pointers for one namespace; the publisher
  points each.
- A route on chain, a listing of a bucket's paths, and routes on the
  gateway's own host forms.
- A token on a gateway. Browser headers keep pages from spending on a
  loopback gateway, and a public gateway serves anyone.
- A keystore, a pool or a daily allowance on the gateway. An operator funds
  a gateway from outside, with capabilities, and the caps bound its spend.
- A capability chosen per page or per host. The gateway pays every pull with
  the capabilities it holds, in the [order of payment](#order-of-payment).
- Keys that outlive a restart. `decdn pool assign --gateway --watch` funds
  the new key.
- Authentication of the API. A proxy in front of the gateway gives it.
