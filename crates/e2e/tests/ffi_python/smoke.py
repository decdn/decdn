"""An application that downloads and streams through the decdn package.

`ffi_python.rs` runs it against a local chain and node, with its settings as
one JSON argument. It uses the standard library only.
"""

import asyncio
import json
import sys
import time
import urllib.request
from pathlib import Path

import decdn

SETTINGS = json.loads(sys.argv[1])
SCRATCH = Path(SETTINGS["scratch"])
SMALL, LARGE = SETTINGS["blobs"]["small"], SETTINGS["blobs"]["large"]
UNREAD, BUNDLE = SETTINGS["blobs"]["unread"], SETTINGS["bundle"]
# The bundle with another blob at `a/small.bin`.
WARM, NEXT_BUNDLE = SETTINGS["blobs"]["warm"], SETTINGS["next_bundle"]
CLIENT = SCRATCH / "client"

# What the node charges for a MiB, in micro-USDC.
RATE = 10

# A key's own USDC.
OWN = decdn.Funds.OWN()


class Key:
    """A key that pays. Its `short` capability runs out a few MiB into the
    large blob, and its `ample` one does not. One that pays for itself has
    neither."""

    def __init__(self, name):
        key = SETTINGS["keys"][name]
        self.bytes = bytes.fromhex(key["key"].removeprefix("0x"))
        if "short" in key:
            self.short = decdn.Funds.CAPABILITY(key["short"])
            self.ample = decdn.Funds.CAPABILITY(key["ample"])
        self.address = key["address"]


MAIN = Key("main")


class Swapper(decdn.FundingListener):
    """Answers a capability that runs low with `capability` for `key`, as an
    application that asks its backend does."""

    def __init__(self, key, capability):
        self.key, self.capability = key, capability
        self.download = None
        self.events = []

    def running_low(self, event):
        self.events.append(event)
        # A backend takes a while.
        time.sleep(0.5)
        self.download.swap(self.key.bytes, self.capability.token)


class Notices(decdn.FundingListener):
    """Notes each replaced pool and each fault it hears of."""

    def __init__(self):
        self.replaced, self.warnings = [], []

    def pool_replaced(self, event):
        self.replaced.append((event.closed, event.opened))

    def warning(self, message):
        self.warnings.append(message)


class Deaf(decdn.FundingListener):
    """Defines none of the listener's methods: each call it gets is ignored."""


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
    download = client.get(SMALL["uri"], str(out), MAIN.bytes, MAIN.ample)
    await download.wait()
    check_file(out, SMALL)
    assert download.progress() == progress, download.progress()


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


async def a_bundle_replaces_only_files_of_a_bundle(client):
    out = SCRATCH / "replace"
    get = lambda bundle: client.get(bundle["uri"], str(out), MAIN.bytes, MAIN.ample).wait()
    out.mkdir()
    (out / "large.bin").write_bytes(b"mine")
    error = await raises(decdn.GetError.Other, get(BUNDLE))
    assert "large.bin" in error.reason, error
    assert (out / "large.bin").read_bytes() == b"mine"
    assert not (out / "a").exists()

    (out / "large.bin").unlink()
    await get(BUNDLE)
    check_file(out / "a" / "small.bin", SMALL)
    # A new version of it.
    await get(NEXT_BUNDLE)
    check_file(out / "a" / "small.bin", WARM)
    check_file(out / "large.bin", LARGE)


async def a_file_that_fails_is_named(client):
    out = SCRATCH / "failed"
    out.mkdir()
    # A directory cannot be where a file is.
    (out / "a").write_bytes(b"")
    download = client.get(BUNDLE["uri"], str(out), MAIN.bytes, MAIN.ample)
    error = await raises(decdn.GetError.Files, download.wait())
    assert [file.path for file in error.files] == ["a/small.bin"], error.files
    check_file(out / "large.bin", LARGE)


async def a_download_carries_the_namespace_of_its_uri(client):
    out = str(SCRATCH / "namespace.bin")
    # The node reads its origin for the namespaces it serves, and 7 is not one.
    # The blob is nowhere else.
    await finds_no_node(client.get(UNREAD["uri"] + "?ns=7", out, MAIN.bytes, MAIN.ample))
    await client.get(UNREAD["uri"], out, MAIN.bytes, MAIN.ample).wait()
    check_file(Path(out), UNREAD)


async def a_linked_store_is_refused_before_any_node_is_asked(client):
    out = SCRATCH / "linked" / "blob.bin"
    out.parent.mkdir()
    store_of(out).symlink_to(SCRATCH, target_is_directory=True)
    # No node serves this one, so a download that asks looks until cancelled.
    download = client.get(UNREAD["uri"] + "?ns=7", str(out), MAIN.bytes, MAIN.ample)
    error = await raises(decdn.GetError.Other, asyncio.wait_for(download.wait(), 10))
    assert "is a link" in str(error), error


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


async def a_cancel_in_the_middle_of_a_deposit_names_it(client):
    """The manifest is the first thing a bundle pays for, so its fetch opens
    the key's pool."""
    key, out = Key("own"), SCRATCH / "deposit"
    rpc("evm_setAutomine", False)
    try:
        download = client.get(BUNDLE["uri"], str(out / "bundle"), key.bytes, OWN)
        # The pool may spend the key's USDC, and then it does.
        await sends(key, 1)
        rpc("evm_mine")
        await sends(key, 2)
        download.cancel()
        error = await raises(decdn.GetError.DepositUnconfirmed, download.wait())
        assert "openPool" in error.reason, error
        # It is nothing to a download that someone else pays for.
        await client.get(SMALL["uri"], str(out / "small.bin"), MAIN.bytes, MAIN.ample).wait()
    finally:
        rpc("evm_setAutomine", True)
        rpc("evm_mine")


async def sends(key, count):
    """`key` has sent `count` transactions."""
    while int(rpc("eth_getTransactionCount", key.address, "pending"), 16) < count:
        await asyncio.sleep(0.1)


async def a_download_says_what_pays_for_it(client):
    """An application whose backend gave it no capability spends nothing."""
    key = Key("own")
    assert decdn.address_of(key.bytes) == key.address, key.address
    out = str(SCRATCH / "unpaid.bin")
    for start in [
        lambda: client.get(SMALL["uri"], out, key.bytes),
        lambda: client.stream(SMALL["uri"], key.bytes),
        lambda: client.get(SMALL["uri"], out, key.bytes, None),
    ]:
        try:
            start()
        except (TypeError, ValueError, AttributeError) as error:
            print(f"  {error!r}", flush=True)
            continue
        raise AssertionError("nothing pays for it")


async def a_key_that_cannot_pay_is_told_so(client):
    key = Key("broke")
    download = client.get(SMALL["uri"], str(SCRATCH / "broke.bin"), key.bytes, OWN)
    error = await raises(decdn.GetError.OwnFunds, download.wait())
    assert key.address.lower() in error.reason.lower(), error


async def a_key_pays_for_itself(client):
    key, out = Key("own"), SCRATCH / "own.bin"
    while True:
        download = client.get(SMALL["uri"], str(out), key.bytes, OWN)
        try:
            await download.wait()
            break
        except decdn.GetError.OwnFunds as error:
            # The node takes a while to see the new pool.
            print(f"  {error!r}", flush=True)
            await asyncio.sleep(1)
    check_file(out, SMALL)
    try:
        download.swap(MAIN.bytes, MAIN.ample.token)
    except decdn.GetError.InvalidArgument:
        return
    raise AssertionError("it has no capability to swap")


async def pays_for_itself(client, key, blob, out, listener=None):
    """Download `blob` to `out`, paid by `key`'s own pool, once the node sees
    the pool."""
    while True:
        try:
            await client.get(blob["uri"], str(out), key.bytes, OWN, listener).wait()
            return
        except decdn.GetError.OwnFunds as error:
            # The node takes a while to see a new pool.
            print(f"  {error!r}", flush=True)
            await asyncio.sleep(1)


async def a_closed_pool_of_the_key_is_replaced_and_told(client):
    """The owner closes the key's pool elsewhere. The next download adopts or
    opens another, and tells the application which pool to reclaim, before
    its wait returns."""
    key, closer = Key("closer"), SETTINGS["closer"]
    out = SCRATCH / "closer"
    blobs = SETTINGS["blobs"]
    heard = Notices()
    await pays_for_itself(client, key, blobs["before_close"], out / "before.bin", heard)
    assert heard.replaced == [], heard.replaced
    await sends_and_mines(closer["close"])
    await pays_for_itself(client, key, blobs["after_close"], out / "after.bin", heard)
    check_file(out / "after.bin", blobs["after_close"])
    assert heard.replaced == [(closer["first"], closer["second"])], heard.replaced


async def a_size_its_bundle_gets_wrong_is_a_warning(client):
    """The file lands, and the listener hears that its size differs, before the
    wait returns. A listener without the method changes nothing."""
    bundle, out = SETTINGS["sized_bundle"], SCRATCH / "sized"
    await client.get(bundle["uri"], str(out / "deaf"), MAIN.bytes, MAIN.ample, Deaf()).wait()
    heard = Notices()
    await client.get(bundle["uri"], str(out / "heard"), MAIN.bytes, MAIN.ample, heard).wait()
    check_file(out / "heard" / "small.bin", SMALL)
    assert any("manifest says 7 bytes" in line for line in heard.warnings), heard.warnings
    assert heard.replaced == [], heard.replaced


async def sends_and_mines(transaction):
    """Send `transaction` as its `from`, and wait until it mines."""
    rpc("anvil_impersonateAccount", transaction["from"])
    sent = rpc("eth_sendTransaction", transaction)
    while (receipt := rpc("eth_getTransactionReceipt", sent)) is None:
        await asyncio.sleep(0.1)
    assert receipt["status"] == "0x1", receipt


def content(blob):
    return Path(blob["path"]).read_bytes()


async def read_all(reader, offset, end):
    """The bytes of `reader` from `offset` to `end`."""
    parts = []
    while offset < end:
        part = await reader.read(offset, min(end - offset, 1 << 20))
        assert part, f"no byte at {offset} of {end}"
        parts.append(part)
        offset += len(part)
    return b"".join(parts)


def readers():
    """Where the client keeps what each open reader fetched."""
    streams = CLIENT / "streams"
    return list(streams.iterdir()) if streams.exists() else []


async def closes(reader):
    """End `reader`, the only one, which deletes what it fetched."""
    await reader.finish()
    await raises(decdn.GetError.Cancelled, reader.size())
    assert not readers(), readers()


async def a_reader_reads_anywhere(client):
    blob, key = content(LARGE), Key("reader")
    reader = client.stream(LARGE["uri"], key.bytes, key.ample, read_ahead=2 << 20)
    size = await reader.size()
    assert size == len(blob), size
    tail = size - 100_000
    for offset, end in [(0, 3 << 20), (tail, size), (5, 1000), (10 << 20, 11 << 20)]:
        assert await read_all(reader, offset, end) == blob[offset:end], (offset, end)
    assert await reader.read(size, 10) == b""
    assert await reader.read(0, 0) == b""
    try:
        await asyncio.wait_for(reader.read(20 << 20, 10), 0.001)
    except asyncio.TimeoutError:
        # Given up on purpose, as a player that seeks does.
        pass
    assert await read_all(reader, 0, size) == blob
    assert len(readers()) == 1, readers()
    await closes(reader)


async def a_seek_pays_for_no_more_than_the_read_ahead(client):
    """Its capability pays for about 3 MiB: enough for 1 MiB of read-ahead at
    each of two places, and not for the default one."""
    key, blob = Key("seeker"), content(LARGE)
    reader = client.stream(LARGE["uri"], key.bytes, key.short, read_ahead=1 << 20)
    for offset in [0, 20 << 20]:
        part = await asyncio.wait_for(reader.read(offset, 1000), 20)
        assert part == blob[offset : offset + len(part)], offset
        # It reads ahead, and stops there.
        await asyncio.sleep(1)
    await closes(reader)


async def a_reader_reads_one_file_of_a_bundle(client):
    key = Key("reader")
    reader = client.stream(BUNDLE["uri"] + "a/small.bin", key.bytes, key.ample)
    blob = content(SMALL)
    # The first read is not at the start, and its size is not known yet.
    assert await read_all(reader, 500_000, 600_000) == blob[500_000:600_000]
    assert await reader.size() == len(blob)
    await closes(reader)
    reader = client.stream(BUNDLE["uri"] + "b/small.bin", key.bytes, key.ample)
    error = await raises(decdn.GetError.Other, reader.size())
    assert "b/small.bin" in error.reason, error
    await raises(decdn.GetError.Other, reader.read(0, 1))
    try:
        client.stream(BUNDLE["uri"], key.bytes, key.ample)
    except decdn.GetError.InvalidArgument:
        return
    raise AssertionError("a whole bundle is no file")


async def an_open_reader_holds_up_only_its_own_key(client):
    key, out = Key("reader"), SCRATCH / "beside"
    reader = client.stream(LARGE["uri"], key.bytes, key.ample)
    await reader.read(0, 1000)
    same = client.get(SMALL["uri"], str(out / "same.bin"), key.bytes, key.ample)
    other = client.get(LARGE["uri"], str(out / "other.bin"), MAIN.bytes, MAIN.ample)
    await other.wait()
    check_file(out / "other.bin", LARGE)
    assert same.progress().total is None, same.progress()
    await read_all(reader, 0, 4 << 20)
    reader.cancel()
    await same.wait()
    check_file(out / "same.bin", SMALL)


async def a_readers_capability_that_runs_low_is_raised(client):
    key = Key("streamed")
    listener = Swapper(key, key.ample)
    reader = client.stream(LARGE["uri"], key.bytes, key.short, listener)
    listener.download = reader
    blob = content(LARGE)
    assert await read_all(reader, 0, len(blob)) == blob
    assert len(listener.events) == 1, listener.events
    await closes(reader)


async def a_reader_goes_on_after_a_late_swap():
    """The new capability comes once the read has failed. That takes the minute
    a fetch waits for one, so it runs beside the other parts."""
    client, key = await open_client(SCRATCH / "late"), Key("late")
    try:
        reader = client.stream(LARGE["uri"], key.bytes, key.short)
        blob, got = content(LARGE), b""
        try:
            while True:
                got += await reader.read(len(got), 1 << 20)
        except decdn.GetError.NewCapability:
            # The capability is spent, and nobody swapped it in time.
            pass
        assert got and got == blob[: len(got)], len(got)
        # What it has is still there, with nothing to pay for more.
        again = read_all(reader, 0, len(got))
        assert await asyncio.wait_for(again, 5) == got
        reader.swap(key.bytes, key.ample.token)
        rest = read_all(reader, len(got), len(blob))
        assert await asyncio.wait_for(rest, 60) == blob[len(got) :]
    finally:
        await client.shutdown()


async def a_reader_outlives_a_read_that_fails(client):
    """Its key cannot pay for the gas of its pool, and then it can."""
    key = Key("gasless")
    reader = client.stream(SMALL["uri"], key.bytes, OWN)
    await raises(decdn.GetError.OwnFunds, reader.read(0, 1000))
    rpc("anvil_setBalance", key.address, hex(10**18))
    blob = content(SMALL)
    while True:
        try:
            part = await reader.read(0, 1000)
            break
        except decdn.GetError.OwnFunds as error:
            # The node takes a while to see the new pool.
            print(f"  {error!r}", flush=True)
            await asyncio.sleep(1)
    assert part == blob[: len(part)]
    assert await read_all(reader, len(part), len(blob)) == blob[len(part) :]
    await closes(reader)


async def a_data_directory_serves_one_client_at_a_time(client):
    await raises(decdn.GetError.Busy, open_client())


async def a_client_pays_no_more_than_its_limit(_client):
    out = SCRATCH / "limit"
    client = await open_client(out / "client", max_rate_per_mb=RATE - 1)
    key = Key("waiting")
    unpaid = client.get(SMALL["uri"], str(out / "dear.bin"), key.bytes, key.ample)
    error = await raises(decdn.GetError.PriceLimit, unpaid.wait())
    assert f"is {RATE} micro-USDC per MB" in str(error), error
    assert (error.lowest_quote, error.limit) == (RATE, RATE - 1), error
    assert unpaid.progress().received == 0
    await client.shutdown()
    client = await open_client(out / "client", max_rate_per_mb=RATE, min_throughput_bps=1)
    await client.get(SMALL["uri"], str(out / "cheap.bin"), key.bytes, key.ample).wait()
    await client.shutdown()


async def a_closed_pool_is_the_publishers_to_fix(client):
    await sends_and_mines(SETTINGS["close_pool"])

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
    late = asyncio.create_task(a_reader_goes_on_after_a_late_swap())
    try:
        for part in [
            a_blob_downloads_to_a_file,
            a_bundle_downloads_whole_or_one_file_of_it,
            a_bundle_replaces_only_files_of_a_bundle,
            a_file_that_fails_is_named,
            a_download_carries_the_namespace_of_its_uri,
            a_linked_store_is_refused_before_any_node_is_asked,
            a_cancelled_download_resumes_at_once,
            a_capability_that_runs_low_is_raised,
            a_capability_that_runs_low_is_replaced_by_another_keys,
            a_download_cancelled_while_it_waits_for_a_swap_resumes,
            a_download_says_what_pays_for_it,
            a_key_that_cannot_pay_is_told_so,
            # The next part finds the pool, and deposits nothing more.
            a_cancel_in_the_middle_of_a_deposit_names_it,
            a_key_pays_for_itself,
            a_closed_pool_of_the_key_is_replaced_and_told,
            a_size_its_bundle_gets_wrong_is_a_warning,
            a_reader_reads_anywhere,
            a_seek_pays_for_no_more_than_the_read_ahead,
            a_reader_reads_one_file_of_a_bundle,
            an_open_reader_holds_up_only_its_own_key,
            a_readers_capability_that_runs_low_is_raised,
            a_reader_outlives_a_read_that_fails,
            a_data_directory_serves_one_client_at_a_time,
            a_client_pays_no_more_than_its_limit,
            # Last: the publisher pays for nothing after it.
            a_closed_pool_is_the_publishers_to_fix,
        ]:
            if part is a_closed_pool_is_the_publishers_to_fix:
                print(a_reader_goes_on_after_a_late_swap.__name__, flush=True)
                await asyncio.wait_for(late, 120)
            started = time.monotonic()
            print(part.__name__, flush=True)
            await asyncio.wait_for(part(client), 60)
            print(f"  {time.monotonic() - started:.1f} s", flush=True)
        late.result()
    finally:
        # An interpreter that exits with a client open can crash.
        late.cancel()
        [ended] = await asyncio.gather(late, return_exceptions=True)
        print(f"late swap: {ended!r}", flush=True)
        await client.shutdown()
    # Another client can have the directory now.
    await (await open_client()).shutdown()


asyncio.run(main())
