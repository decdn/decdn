# @decdn/client

Download and stream files from [deCDN](https://decdn.org), a decentralized CDN, in Node.js. Nodes serve content by its BLAKE3 hash. The package verifies every byte and pays the nodes per megabyte in USDC.

It is the deCDN client itself, built from Rust. It needs no `decdn` program beside your application and has no JavaScript dependencies.

> **Status: early.** deCDN runs on a public Arbitrum Sepolia testnet. APIs and wire formats change without compatibility shims until mainnet. Use the latest version.

```bash
npm install @decdn/client
```

It runs on Node.js 22.12 or later, on Linux (glibc 2.28 or later, or musl, such as Alpine), macOS and Windows, on x64 and arm64. npm installs the build for your platform as an optional dependency, so do not install with `--omit=optional`. A `node_modules` directory works only on the platform it was installed on.

On Linux it needs the CA certificates of the system, which Debian's slim images, such as `node:24-slim`, do not have. Install them in the image:

```dockerfile
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates
```

**In a browser, or looking for a version before 0.4?** `@decdn/client` before 0.4 is another package under this name: an HTTP client for a `decdn gateway`, local or public ([decdn/sdk-typescript](https://github.com/decdn/sdk-typescript)). Its API is different, and it runs in browsers, which this one does not. Its last version is 0.2.0, and it gets no more. To stay on it, install `@decdn/client@0.2.0`. A page can also read from a public gateway with `fetch` alone.

## Download a file

```ts
import { randomBytes } from "node:crypto";

import { addressOf, Client } from "@decdn/client";

// The contract addresses are in
// https://github.com/decdn/decdn/blob/main/contracts/deployments/421614.json
const client = await Client.open({
  dataDir: "decdn-data",
  governanceRpcUrl: "https://sepolia-rollup.arbitrum.io/rpc",
  governanceChainId: 421614,
  operatorRegistry: "0x…", // OperatorRegistry
  paymentRpcUrl: "https://sepolia-rollup.arbitrum.io/rpc",
  paymentChainId: 421614,
  paymentPool: "0x…", // PaymentPool
  // Optional: lets a download fall back to its namespace's origins.
  originAssignment: "0x…", // OriginAssignment
  // Optional: when only one node delivers, and slower than this in bytes per
  // second, moves the download to another node that can take it.
  minThroughputBps: 1_000_000,
});

/** Asks your backend for a `dcap1:` token for `address`. */
declare function askBackend(address: string): Promise<string>;

const key = randomBytes(32); // Store it: what pays is tied to this key.
const capability = await askBackend(addressOf(key));

const download = client.get("decdn:<hash>", "video.mp4", {
  key,
  funds: { capability },
});
await download.wait();
await client.shutdown();
```

`<hash>` is the file's BLAKE3 hash, 64 hex characters, and comes from its publisher.

`get` returns at once, so await `download.wait()`: it rejects if the download fails. A download that fails before anything waits for it is a warning of the process. `download.progress()` says how far it is, and `download.cancel()` stops it. The same `get` resumes from what reached the disk. A URI can also name a bundle (`decdn:<hash>/`) or one file of it (`decdn:<hash>/path/to/file`). Those land in a directory.

The process stays up until each download ends. An open client or reader does not keep it up, and a process that exits stops its clients at once. The next `get` resumes what that interrupted. With `"own"` funds, await `client.shutdown()` before the process ends: an exit in the middle of a deposit loses track of it. The USDC still reaches a pool of the key's, and a later download uses it, but one that starts before it arrives deposits again.

## Say who pays

Each download names its funds. There is no default, so a missing token is an error and never a payment.

- `{ capability: token }`: a publisher pays. Its backend signs a token for your key's address, with a spending cap and an expiry ([how to sign one](https://github.com/decdn/decdn/blob/main/docs/sponsor.md)).
- `"own"`: your key pays with its own USDC, and with ETH for gas. The download deposits `deposit` micro-USDC, 10 USDC by default, and tops that up as it spends. What it does not spend stays in the key's pool for later downloads. The deposit is no limit on the cost: `maxRatePerMb` caps what a node may charge for a MiB, 20 micro-USDC by default (about 0.019 USDC for a GB). 1000 accepts any price. Both are settings of `Client.open`.

Keep a key for as long as its capability or pool is in use, and keep `dataDir` with it: it records what each key has spent.

Amounts are in micro-USDC, and all counts are whole numbers.

## Renew a capability

`onRunningLow` hears once of each capability that runs low, while the download goes on:

```ts
const renewed = client.get("decdn:<hash>", "video.mp4", {
  key,
  funds: { capability },
  async onRunningLow(event) {
    // The cap counts what the key has spent already. Raise the old cap by more
    // than `event.projectedNeed`, and move the expiry on.
    renewed.swap(key, await askBackend(addressOf(key)));
  },
});
```

If it throws or rejects, the process emits a warning, and it does not hear of that capability again. Once nothing is left to pay with, the download waits a minute for a swap and then fails with `NEW_CAPABILITY`. Start it again with a new token, and it resumes.

## Hear of a replaced pool

With `"own"` funds, a download whose pool no longer takes deposits adopts another open pool of the key, or opens one, and pays out of that. This happens as the download starts, when the pool was closed elsewhere, or partway. The old pool may still hold USDC to reclaim once its dispute window ends. As the download or reader ends, also when it fails or is cancelled, the process emits a `DecdnWarning` with the code `POOL_REPLACED` for each replaced pool. Its message names both pools. A fault that does not end the download by itself, such as a key too short of USDC to top its pool up, is a `DecdnWarning` too, with no code. The download can still fail later, and its `wait()` says so. A process that exits before the download or reader ends does not hear of it: await `client.shutdown()` first.

Node.js also prints each warning to stderr, unless it runs with `--no-warnings`. A process can listen for them:

```ts
process.on("warning", (warning) => {
  if (warning.name === "DecdnWarning" && "code" in warning && warning.code === "POOL_REPLACED") {
    console.warn(`reclaim later: ${warning.message}`);
  }
});
```

## Stream a file

`Client.stream` reads at any offset, for a player or a file view. It pays for what you read and for a read-ahead, 16 MiB by default:

```ts
import { Readable } from "node:stream";

async function* range(uri: string, start: number, end?: number) {
  const reader = client.stream(uri, { key, funds: { capability } });
  try {
    const until = Math.min(end ?? Infinity, await reader.size());
    for (let offset = start; offset < until; ) {
      const part = await reader.read(offset, Math.min(until - offset, 1 << 20));
      yield part;
      offset += part.length;
    }
  } finally {
    await reader.finish();
  }
}

Readable.from(range("decdn:<hash>", 1000)).pipe(process.stdout);
```

The downloads and readers of one key run one after another, and an open reader holds its key. Use a key each for what must run at once.

## Errors

A client, download or reader fails with a `DecdnError`, whose `code` says why:

```ts
import { DecdnError } from "@decdn/client";

try {
  await download.wait();
} catch (error) {
  if (!(error instanceof DecdnError)) throw error;
  for (const { path, reason } of error.files) console.error(`${path}: ${reason}`);
  if (error.code === "NEW_CAPABILITY") console.error("ask for a new token");
}
```

| Code | What happened |
|---|---|
| `NEW_CAPABILITY` | The capability is spent, expired or refused. Get a new one. |
| `PUBLISHER_POOL` | The publisher's pool cannot pay. The publisher tops it up. |
| `OWN_FUNDS` | The key lacks USDC or ETH, or the nodes refuse its pool. The message says which. If the pool holds most of its deposit and the nodes still refuse it, set a larger `deposit`: more USDC in the wallet does not help. |
| `PRICE_LIMIT` | Every node that has the content asks for more than `maxRatePerMb`. The message names the lowest price. A client with a higher limit resumes the download. A bundle fails with it only for its list of files: a file is under `FILES`. |
| `NO_PROGRESS` | No byte arrived for 10 minutes, as when no node has the content. |
| `DEPOSIT_UNCONFIRMED` | A deposit of the key's own USDC was sent and is not known to have arrived. The content can be in place. Start the download again with the same client: it waits up to a minute for that deposit. It deposits again only once that deposit has arrived or is lost, and otherwise fails the same way. A client opened anew does not know of the deposit. |
| `KEY_IN_USE` | Another download or reader pays with the key of a swap. |
| `BUSY` | Another client uses the data directory. |
| `FILES` | Some files of a bundle failed: `error.files` names them. The reason of a file that every node sells for more than `maxRatePerMb` names the lowest price. |
| `CANCELLED` | The download was cancelled, or its client shut down. |
| `INVALID_ARGUMENT` | A setting or an argument is wrong. The message names it. |
| `OTHER` | Anything else, such as an RPC endpoint that does not answer. The message says what. |

## License

MIT or Apache-2.0, at your option.
