"""An application that downloads through the decdn bindings.

`ffi_python.rs` runs it against a local chain and node, with its settings as
one JSON argument. It uses the standard library only.
"""

import asyncio
import json
import sys
import time
import urllib.request
from pathlib import Path

import decdn_ffi as decdn

SETTINGS = json.loads(sys.argv[1])
SCRATCH = Path(SETTINGS["scratch"])
SMALL, LARGE = SETTINGS["blobs"]["small"], SETTINGS["blobs"]["large"]
UNREAD, BUNDLE = SETTINGS["blobs"]["unread"], SETTINGS["bundle"]
CLIENT = SCRATCH / "client"

# What the node charges for a MiB, in micro-USDC.
RATE = 10


class Key:
    """A key that pays. Its `short` token runs out a few MiB into the large
    blob, and its `ample` one does not."""

    def __init__(self, name):
        key = SETTINGS["keys"][name]
        self.bytes = bytes.fromhex(key["key"].removeprefix("0x"))
        self.short, self.ample = key.get("short"), key.get("ample")


MAIN = Key("main")


class Swapper(decdn.FundingListener):
    """Answers a capability that runs low with `token` for `key`, as an
    application that asks its backend does."""

    def __init__(self, key, token):
        self.key, self.token = key, token
        self.download = None
        self.events = []

    def running_low(self, event):
        self.events.append(event)
        # A backend takes a while.
        time.sleep(0.5)
        self.download.swap(self.key.bytes, self.token)


class Failing(decdn.FundingListener):
    def __init__(self):
        self.events = []

    def running_low(self, event):
        self.events.append(event)
        raise RuntimeError("no backend")


async def open_client(data_dir=CLIENT, **settings):
    config = {**SETTINGS["network"], **settings}
    return await decdn.Client.open(decdn.ClientConfig(data_dir=str(data_dir), **config))


async def raises(error, awaitable):
    try:
        await awaitable
    except error as e:
        return e
    raise AssertionError(f"expected {error}")


def check_file(path, blob):
    assert path.read_bytes() == Path(blob["path"]).read_bytes(), f"{path} is wrong"


def store_of(out):
    """Where a download to `out` keeps its bytes until it is whole."""
    return out.with_name(out.name + ".decdn")


async def finds_no_node(download):
    """No node serves `download`, which looks for one until cancelled."""
    await asyncio.sleep(3)
    assert download.progress().received == 0, download.progress()
    download.cancel()
    await raises(decdn.GetError.Cancelled, download.wait())


async def a_blob_downloads_to_a_file(client):
    out = SCRATCH / "blob" / "small.bin"
    download = client.get(SMALL["uri"], str(out), MAIN.bytes, MAIN.ample)
    await download.wait()
    check_file(out, SMALL)
    size = out.stat().st_size
    progress = download.progress()
    assert (progress.received, progress.total) == (size, size), progress
    assert [path.name for path in out.parent.iterdir()] == ["small.bin"]
    # It is there already.
    await client.get(SMALL["uri"], str(out), MAIN.bytes, MAIN.ample).wait()
    check_file(out, SMALL)


async def a_bundle_downloads_whole_or_one_file_of_it(client):
    out = SCRATCH / "bundle"
    whole, one = out / "whole", out / "one"
    download = client.get(BUNDLE["uri"], str(whole), MAIN.bytes, MAIN.ample)
    await download.wait()
    check_file(whole / "a" / "small.bin", SMALL)
    check_file(whole / "large.bin", LARGE)
    assert download.progress().received > Path(LARGE["path"]).stat().st_size
    uri = BUNDLE["uri"] + "a/small.bin"
    await client.get(uri, str(one), MAIN.bytes, MAIN.ample).wait()
    check_file(one / "a" / "small.bin", SMALL)
    assert not (one / "large.bin").exists()
    uri = BUNDLE["uri"] + "b/small.bin"
    error = await raises(
        decdn.GetError.Other, client.get(uri, str(one), MAIN.bytes, MAIN.ample).wait()
    )
    assert "b/small.bin" in error.reason, error


async def a_download_carries_the_namespace_of_its_uri(client):
    out = str(SCRATCH / "namespace.bin")
    # The node reads its origin for the namespaces it serves, and 7 is not one.
    # The blob is nowhere else.
    await finds_no_node(client.get(UNREAD["uri"] + "?ns=7", out, MAIN.bytes, MAIN.ample))
    await client.get(UNREAD["uri"], out, MAIN.bytes, MAIN.ample).wait()
    check_file(Path(out), UNREAD)


async def a_cancelled_download_resumes_at_once(client):
    out = SCRATCH / "cancel" / "large.bin"
    download = client.get(LARGE["uri"], str(out), MAIN.bytes, MAIN.ample)
    # The first bytes of a download are in memory, and a cancel loses them.
    while download.progress().received < 1 << 20:
        await asyncio.sleep(0.001)
    download.cancel()
    await raises(decdn.GetError.Cancelled, download.wait())
    assert not out.exists()
    assert store_of(out).is_dir()
    await client.get(LARGE["uri"], str(out), MAIN.bytes, MAIN.ample).wait()
    check_file(out, LARGE)
    assert not store_of(out).exists()


async def swapped(client, out, key, listener):
    """A download that `key`'s short token cannot pay for, and `listener`'s
    swap can."""
    download = client.get(LARGE["uri"], str(out), key.bytes, key.short, listener)
    listener.download = download
    await download.wait()
    check_file(out, LARGE)
    # The signal repeats as the headroom shrinks, and the application hears of
    # each capability once.
    assert len(listener.events) == 1, listener.events
    event = listener.events[0]
    assert event.headroom < event.projected_need, event
    assert event.expires_at > time.time(), event


async def a_capability_that_runs_low_is_raised(client):
    key = Key("raised")
    await swapped(client, SCRATCH / "raised.bin", key, Swapper(key, key.ample))


async def a_capability_that_runs_low_is_replaced_by_another_keys(client):
    listener = Swapper(MAIN, MAIN.ample)
    await swapped(client, SCRATCH / "replaced.bin", Key("replaced"), listener)


async def a_download_cancelled_while_it_waits_for_a_swap_resumes(client):
    key, listener = Key("waiting"), Failing()
    out = SCRATCH / "waiting.bin"
    download = client.get(LARGE["uri"], str(out), key.bytes, key.short, listener)
    received = -1
    while received <= 0 or received != download.progress().received:
        received = download.progress().received
        await asyncio.sleep(2)
    # Its listener failed, which the download ignores.
    assert len(listener.events) == 1, listener.events
    download.cancel()
    # The wait for a swap takes a minute.
    await asyncio.wait_for(raises(decdn.GetError.Cancelled, download.wait()), 20)
    await client.get(LARGE["uri"], str(out), key.bytes, key.ample).wait()
    check_file(out, LARGE)


async def a_key_pays_for_itself(client):
    key, out = Key("own"), SCRATCH / "own.bin"
    while True:
        download = client.get(SMALL["uri"], str(out), key.bytes)
        try:
            await download.wait()
            break
        except decdn.GetError as error:
            # The node takes a while to see the new pool.
            print(f"  {error!r}", flush=True)
            await asyncio.sleep(1)
    check_file(out, SMALL)
    try:
        download.swap(MAIN.bytes, MAIN.ample)
    except decdn.GetError.Other:
        return
    raise AssertionError("it has no capability to swap")


async def a_data_directory_serves_one_client_at_a_time(client):
    await raises(decdn.GetError.Busy, open_client())


async def a_client_pays_no_more_than_its_limit(_client):
    out = SCRATCH / "limit"
    client = await open_client(out / "client", max_rate_per_mb=RATE - 1)
    key = Key("waiting")
    await finds_no_node(client.get(SMALL["uri"], str(out / "dear.bin"), key.bytes, key.ample))
    await client.shutdown()


async def a_closed_pool_is_the_publishers_to_fix(client):
    close = SETTINGS["close_pool"]
    rpc("anvil_impersonateAccount", close["from"])
    closed = rpc("eth_sendTransaction", close)
    while (receipt := rpc("eth_getTransactionReceipt", closed)) is None:
        await asyncio.sleep(0.1)
    assert receipt["status"] == "0x1", receipt

    # The node takes a while to see it.
    attempt = 0
    while True:
        attempt += 1
        out = SCRATCH / "closed" / f"{attempt}.bin"
        try:
            await client.get(SMALL["uri"], str(out), MAIN.bytes, MAIN.ample).wait()
        except decdn.GetError.PublisherPool:
            return
        await asyncio.sleep(0.5)


def rpc(method, *params):
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    request = urllib.request.Request(
        SETTINGS["network"]["payment_rpc_url"],
        data=json.dumps(body).encode(),
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        answer = json.load(response)
    assert "error" not in answer, answer
    return answer["result"]


async def main():
    client = await open_client()
    try:
        for part in [
            a_blob_downloads_to_a_file,
            a_bundle_downloads_whole_or_one_file_of_it,
            a_download_carries_the_namespace_of_its_uri,
            a_cancelled_download_resumes_at_once,
            a_capability_that_runs_low_is_raised,
            a_capability_that_runs_low_is_replaced_by_another_keys,
            a_download_cancelled_while_it_waits_for_a_swap_resumes,
            a_key_pays_for_itself,
            a_data_directory_serves_one_client_at_a_time,
            a_client_pays_no_more_than_its_limit,
            # Last: the publisher pays for nothing after it.
            a_closed_pool_is_the_publishers_to_fix,
        ]:
            started = time.monotonic()
            print(part.__name__, flush=True)
            await asyncio.wait_for(part(client), 60)
            print(f"  {time.monotonic() - started:.1f} s", flush=True)
    finally:
        # An interpreter that exits with a client open can crash.
        await client.shutdown()
    # Another client can have the directory now.
    await (await open_client()).shutdown()


asyncio.run(main())
