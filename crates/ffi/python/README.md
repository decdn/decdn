# decdn

Download and stream files from [deCDN](https://decdn.org), a decentralized CDN, in Python. Nodes serve content by its BLAKE3 hash. The package verifies every byte and pays the nodes per megabyte in USDC.

It is the deCDN client itself, built from Rust. It needs no `decdn` program beside your application and has no Python dependencies.

> **Status: early.** deCDN runs on a public Arbitrum Sepolia testnet. APIs and wire formats change without compatibility shims until mainnet. Use the latest version.

```bash
pip install decdn
```

Wheels are for Linux (glibc 2.28 or later), macOS and Windows, on x86-64 and ARM64, with Python 3.11 or later. There is none for musl, such as Alpine.

**Looking for 0.1?** `decdn` 0.1 is another package under this name: an HTTP client for a `decdn gateway`, local or public ([decdn/sdk-python](https://github.com/decdn/sdk-python)). Its API is different, and it gets no more versions. To stay on it, pin `decdn==0.1.0`.

## Download a file

```python
import asyncio
import os

import decdn

# The contract addresses are in
# https://github.com/decdn/decdn/blob/main/contracts/deployments/421614.json
CONFIG = decdn.ClientConfig(
    data_dir="decdn-data",
    governance_rpc_url="https://sepolia-rollup.arbitrum.io/rpc",
    governance_chain_id=421614,
    operator_registry="0x…",  # OperatorRegistry
    payment_rpc_url="https://sepolia-rollup.arbitrum.io/rpc",
    payment_chain_id=421614,
    payment_pool="0x…",  # PaymentPool
    # Optional: lets a download fall back to its namespace's origins.
    origin_assignment="0x…",  # OriginAssignment
    # Optional: when only one node delivers, and slower than this in bytes per
    # second, moves the download to another node that can take it.
    min_throughput_bps=1_000_000,
)


def ask_backend(address: str) -> str:
    """Ask your backend for a `dcap1:` token for `address`."""
    raise NotImplementedError


async def main() -> None:
    key = os.urandom(32)  # Store it: what pays is tied to this key.
    token = ask_backend(decdn.address_of(key))
    client = await decdn.Client.open(CONFIG)
    try:
        download = client.get("decdn:<hash>", "video.mp4", key, decdn.Funds.CAPABILITY(token))
        await download.wait()
    finally:
        await client.shutdown()


asyncio.run(main())
```

Always end with `shutdown()`: an interpreter that exits with a client open can crash.

`<hash>` is the file's BLAKE3 hash, 64 hex characters, and comes from its publisher. Paths are `str`.

Keep the `Download` until it ends: dropping it cancels the download. `download.progress()` says how far it is, and `download.cancel()` stops it. The same `get` resumes from what reached the disk. A URI can also name a bundle (`decdn:<hash>/`) or one file of it (`decdn:<hash>/path/to/file`). Those land in a directory.

## Say who pays

Each download names its funds. There is no default, so a missing token is an error and never a payment.

- `Funds.CAPABILITY(token)`: a publisher pays. Its backend signs a token for your key's address, with a spending cap and an expiry ([how to sign one](https://github.com/decdn/decdn/blob/main/docs/sponsor.md)).
- `Funds.OWN()`: your key pays with its own USDC, and with ETH for gas. The download deposits `ClientConfig.deposit` micro-USDC, 10 USDC by default, and tops that up as it spends. What it does not spend stays in the key's pool for later downloads. The deposit is no limit on the cost: `ClientConfig.max_rate_per_mb` caps what a node may charge for a MiB, 20 micro-USDC by default (about 0.019 USDC for a GB). 1000 accepts any price.

Keep a key for as long as its capability or pool is in use, and keep `data_dir` with it: it records what each key has spent.

## Renew a capability

A listener hears once of each capability that runs low, on a thread of its own, while the download goes on:

```python
class Renew(decdn.FundingListener):
    def __init__(self, key: bytes) -> None:
        self.key = key
        self.download: decdn.Download | None = None

    def running_low(self, event: decdn.RunningLow) -> None:
        # The cap counts what the key has spent already. Raise the old cap by
        # more than `event.projected_need`, and move the expiry on.
        token = ask_backend(decdn.address_of(self.key))
        if self.download is not None:
            self.download.swap(self.key, token)


def download_and_renew(
    client: decdn.Client, uri: str, out: str, key: bytes, token: str
) -> decdn.Download:
    listener = Renew(key)
    download = client.get(uri, out, key, decdn.Funds.CAPABILITY(token), listener)
    listener.download = download
    return download
```

An exception in `running_low` is ignored, and the listener does not hear of that capability again. Once nothing is left to pay with, the download waits a minute for a swap and then fails with `GetError.NewCapability`. Start it again with a new token, and it resumes.

## Hear of a replaced pool

With `Funds.OWN()`, a download whose pool no longer takes deposits adopts another open pool of the key, or opens one, and pays out of that. This happens as the download starts, when the pool was closed elsewhere, or partway. The old pool may still hold USDC to reclaim once its dispute window ends. The same listener hears of each replaced pool with both pool ids as the download ends, also when it fails or is cancelled. It also hears of a fault that does not end the download by itself, such as a key too short of USDC to top its pool up. The download can still fail later; its result says so:

```python
class Notices(decdn.FundingListener):
    def pool_replaced(self, event: decdn.PoolReplaced) -> None:
        print(f"pool {event.closed} may hold USDC to reclaim; {event.opened} replaces it")

    def warning(self, message: str) -> None:
        print(f"the download met a fault: {message}")


def download_own(client: decdn.Client, uri: str, out: str, key: bytes) -> decdn.Download:
    return client.get(uri, out, key, decdn.Funds.OWN(), Notices())
```

Each method of `FundingListener` is optional: a subclass hears only what it defines. A method it leaves out raises `NotImplementedError`, which is ignored. Each call runs on a thread other than the download's, and an exception in it is ignored. Two calls can run at once, so a listener must be thread-safe. As a download ends, it waits up to 10 seconds for its listener to hear of each replaced pool and each fault told then. A process that exits before the download ends does not hear of them: call `client.shutdown()` first. Without a listener, the application does not learn of a replaced pool.

## Stream a file

`Client.stream` reads at any offset, for a player or a file view. It pays for what you read and for a read-ahead, 16 MiB by default:

```python
async def copy(client: decdn.Client, uri: str, key: bytes, token: str, out: str) -> None:
    reader = client.stream(uri, key, decdn.Funds.CAPABILITY(token))
    try:
        size, offset = await reader.size(), 0
        with open(out, "wb") as file:
            while offset < size:
                part = await reader.read(offset, 1 << 20)
                file.write(part)
                offset += len(part)
    finally:
        await reader.finish()
```

The downloads and readers of one key run one after another, and an open reader holds its key. Use a key each for what must run at once.

## Errors

A client, download or reader fails with a subclass of `decdn.GetError`:

```python
async def finish(download: decdn.Download) -> bool:
    try:
        await download.wait()
    except decdn.GetError.Files as error:
        for file in error.files:
            print(f"{file.path}: {file.reason}")
    except decdn.GetError.NewCapability as error:
        print(f"ask for a new token: {error.reason}")
    except decdn.GetError as error:
        print(f"failed: {error}")
    else:
        return True
    return False
```

| Error | What happened |
|---|---|
| `NewCapability` | The capability is spent, expired or refused. Get a new one. |
| `PublisherPool` | The publisher's pool cannot pay. The publisher tops it up. |
| `OwnFunds` | The key lacks USDC or ETH, or the nodes refuse its pool. `error.reason` says which. If the pool holds most of its deposit and the nodes still refuse it, set a larger `deposit`: more USDC in the wallet does not help. |
| `PriceLimit` | Every node that has the content asks for more than `max_rate_per_mb`. `error.lowest_quote` is the lowest price and `error.limit` the limit, both in micro-USDC for a MiB. A client with a higher limit resumes the download. A bundle fails with it only for its list of files: a file is under `Files`. |
| `NoProgress` | No byte arrived for 10 minutes, as when no node has the content. |
| `DepositUnconfirmed` | A deposit of the key's own USDC was sent and is not known to have arrived. The content can be in place. Start the download again with the same client: it waits up to a minute for that deposit. It deposits again only once that deposit has arrived or is lost, and otherwise fails the same way. A client opened anew does not know of the deposit. |
| `KeyInUse` | Another download or reader pays with the key of a swap. |
| `Busy` | Another client uses the data directory. |
| `Files` | Some files of a bundle failed: `error.files` names them. The reason of a file that every node sells for more than `max_rate_per_mb` names the lowest price. |
| `Cancelled` | The download was cancelled, or its client shut down. |
| `InvalidArgument` | A setting or an argument is wrong. `error.reason` names it. |
| `Other` | Anything else, such as an RPC endpoint that does not answer. `error.reason` says what. |

An argument of the wrong type is a Python error, such as `TypeError`, and starts nothing.

## License

MIT or Apache-2.0, at your option.
