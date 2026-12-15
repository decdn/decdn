# decdn

Download and stream files from [deCDN](https://decdn.org), a decentralized CDN, in Python. Nodes serve content by its BLAKE3 hash. The package verifies every byte and pays the nodes per megabyte in USDC.

It is the deCDN client itself, built from Rust. It needs no `decdn` program beside your application and has no Python dependencies.

> **Status: early.** deCDN runs on a public Arbitrum Sepolia testnet. APIs and wire formats change without compatibility shims until mainnet. Use the latest version.

```bash
pip install decdn
```

Wheels are for Linux (glibc 2.28 or later), macOS and Windows, on x86-64 and ARM64, with Python 3.11 or later.

**Coming from 0.1?** `decdn` 0.1 was a client for a `decdn gateway` running beside the application. This package replaces it and has another API. To keep the old one, pin `decdn<0.2`.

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
)


def ask_backend(address: str) -> str:
    """Ask your backend for a `dcap1:` token for `address`."""
    raise NotImplementedError


async def main() -> None:
    key = os.urandom(32)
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

`download.progress()` says how far it is, and `download.cancel()` stops it. The same `get` resumes from what reached the disk. A URI can also name a bundle (`decdn:<hash>/`) or one file of it (`decdn:<hash>/path/to/file`). Those land in a directory.

## Say who pays

Each download names its funds. There is no default, so a missing token is an error and never a payment.

- `Funds.CAPABILITY(token)`: a publisher pays. Its backend signs a token for your key's address, with a spending cap and an expiry ([how to sign one](https://github.com/decdn/decdn/blob/main/docs/sponsor.md)).
- `Funds.OWN()`: your key pays with its own USDC, and with ETH for gas. The download deposits `ClientConfig.deposit` micro-USDC, 10 USDC by default, and tops that up as it spends. What it does not spend stays in the key's pool for later downloads.

Keep a key for as long as its capability or pool is in use, and keep `data_dir` with it: it records what each key has spent.

## Renew a capability

A listener hears once of each capability that runs low, on a thread of its own, while the download goes on:

```python
class Renew(decdn.FundingListener):
    def __init__(self, key: bytes) -> None:
        self.key = key
        self.download: decdn.Download | None = None

    def running_low(self, event: decdn.RunningLow) -> None:
        # Ask for a cap that covers more than `event.projected_need`.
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

Without a swap, a spent capability ends the download with `GetError.NewCapability`. Start it again with a new token, and it resumes.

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

Every failure is a `decdn.GetError`, and its subclass says what to do:

| Error | What happened |
|---|---|
| `NewCapability` | The capability is spent, expired or refused. Get a new one. |
| `PublisherPool` | The publisher's pool cannot pay. The publisher tops it up. |
| `OwnFunds` | The key lacks USDC or ETH, or the nodes refuse its pool. |
| `NoProgress` | No byte arrived for 10 minutes, as when no node has the content. |
| `DepositUnconfirmed` | A deposit was sent and is not known to have arrived. |
| `KeyInUse` | Another download or reader pays with the key of a swap. |
| `Busy` | Another client uses the data directory. |
| `Files` | Some files of a bundle failed: `error.files` names them. |
| `Cancelled`, `InvalidArgument`, `Other` | As they say. |

## License

MIT or Apache-2.0, at your option.
