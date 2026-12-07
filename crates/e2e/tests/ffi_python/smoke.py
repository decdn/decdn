"""An application that downloads through the decdn bindings.

`ffi_python.rs` runs it against a local chain, node and `decdn sponsor`, with
its settings as one JSON argument. It uses the standard library only.
"""

import asyncio
import json
import sys
import urllib.request
from pathlib import Path

import decdn_ffi as decdn

SETTINGS = json.loads(sys.argv[1])
SCRATCH = Path(SETTINGS["scratch"])
SMALL, LARGE = SETTINGS["blobs"]["small"], SETTINGS["blobs"]["large"]
UNREAD, BUNDLE = SETTINGS["blobs"]["unread"], SETTINGS["bundle"]

# The node charges 10 micro-USDC a MiB, so a short token runs out a few MiB
# into the large blob, and an ample one does not.
RATE, SHORT, AMPLE = 10, 30, 5_000_000


def post(url, body, **headers):
    """The JSON a server answers the JSON `body` with."""
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"content-type": "application/json", **headers},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


class Backend(decdn.TokenSource):
    """Asks `decdn sponsor` for tokens, as an application's backend does. The
    first `short` of them run out early."""

    def __init__(self, short=0):
        self.short = short
        self.asked = []

    async def token(self, address):
        self.asked.append(address)
        cap = SHORT if len(self.asked) <= self.short else AMPLE
        return await asyncio.to_thread(self.issue, address, cap)

    @staticmethod
    def issue(address, cap):
        sponsor = SETTINGS["sponsor"]
        body = {"signer": address, "spending_cap": cap, "ttl_secs": 86_400}
        url = f"{sponsor['url']}/v1/capabilities"
        return post(url, body, authorization=f"Bearer {sponsor['token']}")["token"]


class Stuck(Backend):
    """Never answers its second ask until told to."""

    def __init__(self):
        super().__init__(short=1)
        self.stuck = asyncio.Event()
        self.answer = False

    async def token(self, address):
        if len(self.asked) == 1 and not self.answer:
            self.asked.append(address)
            self.stuck.set()
            await asyncio.Event().wait()
        return await super().token(address)


class Failing(decdn.TokenSource):
    def __init__(self, error):
        self.error = error

    async def token(self, address):
        raise self.error


async def open_client(name, tokens, **settings):
    data_dir = str(SCRATCH / name / "client")
    config = decdn.ClientConfig(data_dir=data_dir, **SETTINGS["network"], **settings)
    return await decdn.SponsoredClient.open(config, tokens)


async def raises(error, awaitable):
    try:
        await awaitable
    except error as e:
        return e
    raise AssertionError(f"expected {error}")


async def finds_no_node(pull):
    """`pull` is refused by the node, and looks for another until cancelled."""
    await asyncio.sleep(3)
    assert pull.progress().phase == decdn.Phase.FINDING, pull.progress()
    assert pull.progress().received == 0, pull.progress()
    pull.cancel()
    await raises(decdn.ClientError.Cancelled, pull.wait())


def check_file(path, blob):
    assert path.read_bytes() == Path(blob["path"]).read_bytes(), f"{path} is wrong"


async def a_capability_that_runs_out_is_replaced_mid_pull():
    out = SCRATCH / "rekey" / "out"
    size = Path(LARGE["path"]).stat().st_size
    backend = Backend(short=2)
    client = await open_client("rekey", backend)
    pull = client.pull(LARGE["uri"], str(out), "large.bin")
    summary = await pull.wait()
    check_file(out / "large.bin", LARGE)
    # Each for a new key, the last one because the second paid for bytes.
    assert len(backend.asked) == 3, backend.asked
    assert len(set(backend.asked)) == 3, backend.asked
    # Each went on from the bytes the one before it paid for.
    assert summary.files == 1, summary
    assert summary.resumed_bytes > 0, summary
    assert summary.downloaded_bytes + summary.resumed_bytes == size, summary
    progress = pull.progress()
    assert progress.phase == decdn.Phase.DONE, progress
    assert progress.received == progress.total == size, progress
    assert progress.files_done == progress.files_total == 1, progress

    # One client to a data directory, and the next one pays with the stored
    # capability.
    await raises(decdn.ClientError.Busy, open_client("rekey", Backend()))
    await client.shutdown()
    backend = Backend()
    client = await open_client("rekey", backend)
    await client.pull(SMALL["uri"], str(out), "small.bin").wait()
    check_file(out / "small.bin", SMALL)
    assert backend.asked == [], backend.asked
    await client.shutdown()


async def a_pull_cancelled_while_it_waits_for_a_token_resumes():
    out = SCRATCH / "resume" / "out"
    backend = Stuck()
    client = await open_client("resume", backend)
    pull = client.pull(LARGE["uri"], str(out), "large.bin")
    await backend.stuck.wait()
    assert pull.progress().phase == decdn.Phase.AWAITING_TOKEN, pull.progress()
    assert pull.progress().received > 0, pull.progress()
    pull.cancel()
    await raises(decdn.ClientError.Cancelled, pull.wait())
    assert not (out / "large.bin").exists()

    # The spent capability is met again as a bundle's list of files is fetched.
    backend.answer = True
    bundle = await client.pull(BUNDLE["uri"], str(out / "bundle")).wait()
    assert bundle.files == 2, bundle
    summary = await client.pull(LARGE["uri"], str(out), "large.bin").wait()
    check_file(out / "large.bin", LARGE)
    assert summary.resumed_bytes > 0, summary
    # The ask the cancel interrupted is repeated, for the same key.
    first, interrupted, repeated = backend.asked
    assert first != interrupted == repeated, backend.asked
    await client.shutdown()


async def a_pull_cancelled_while_it_downloads_resumes():
    out = SCRATCH / "cancel" / "out"
    client = await open_client("cancel", Backend())
    pull = client.pull(LARGE["uri"], str(out), "large.bin")
    # The first bytes of a download are in memory, and a cancel loses them.
    while (progress := pull.progress()).received < 1 << 20:
        assert progress.phase != decdn.Phase.DONE, progress
        await asyncio.sleep(0.001)
    assert progress.phase == decdn.Phase.DOWNLOADING, progress
    pull.cancel()
    await raises(decdn.ClientError.Cancelled, pull.wait())
    assert not (out / "large.bin").exists()

    # A pull of something else there leaves what it kept.
    await client.pull(SMALL["uri"], str(out), "small.bin").wait()
    summary = await client.pull(LARGE["uri"], str(out), "large.bin").wait()
    check_file(out / "large.bin", LARGE)
    assert summary.resumed_bytes > 0, summary
    assert not (out / ".decdn-partial").exists()
    await client.shutdown()


async def a_bundle_downloads_whole_or_one_file_of_it():
    out = SCRATCH / "bundle" / "out"
    client = await open_client("bundle", Backend())
    summary = await client.pull(BUNDLE["uri"], str(out / "whole")).wait()
    assert summary.files == 2, summary
    check_file(out / "whole" / "a" / "small.bin", SMALL)
    check_file(out / "whole" / "large.bin", LARGE)
    entry = BUNDLE["uri"] + "a/small.bin"
    summary = await client.pull(entry, str(out / "one"), "one.bin").wait()
    assert summary.files == 1, summary
    check_file(out / "one" / "one.bin", SMALL)
    await client.shutdown()


async def a_pull_carries_the_namespace_of_its_uri():
    out = SCRATCH / "namespace" / "out"
    client = await open_client("namespace", Backend())
    # It has its token, and its way to the node.
    await client.pull(SMALL["uri"], str(out), "small.bin").wait()
    # The node reads its origin for the namespaces it serves, and 7 is not
    # one. The blob is nowhere else.
    await finds_no_node(client.pull(UNREAD["uri"] + "?ns=7", str(out), "unread.bin"))
    await client.pull(UNREAD["uri"], str(out), "unread.bin").wait()
    check_file(out / "unread.bin", UNREAD)
    await client.shutdown()


async def a_client_pays_no_more_than_its_limit():
    out = SCRATCH / "limit" / "out"
    client = await open_client("limit", Backend(), max_rate_per_mb=RATE)
    await client.pull(SMALL["uri"], str(out), "small.bin").wait()
    await client.shutdown()
    client = await open_client("limit", Backend(), max_rate_per_mb=RATE - 1)
    await finds_no_node(client.pull(SMALL["uri"], str(SCRATCH / "limit" / "dear")))
    await client.shutdown()


async def a_bundle_whose_capability_runs_out_goes_on_from_its_bytes():
    out = SCRATCH / "bundle-rekey" / "out"
    size = sum(Path(blob["path"]).stat().st_size for blob in (SMALL, LARGE))
    backend = Backend(short=1)
    client = await open_client("bundle-rekey", backend)
    summary = await client.pull(BUNDLE["uri"], str(out)).wait()
    assert len(backend.asked) == 2, backend.asked
    assert summary.files == 2, summary
    assert summary.resumed_bytes > 0, summary
    assert summary.downloaded_bytes + summary.resumed_bytes == size, summary
    assert not (out / ".decdn-partial").exists()
    await client.shutdown()


async def a_pull_of_what_is_there_downloads_nothing():
    out = SCRATCH / "again" / "out"
    client = await open_client("again", Backend())
    await client.pull(SMALL["uri"], str(out), "small.bin").wait()
    summary = await client.pull(SMALL["uri"], str(out), "small.bin").wait()
    assert (summary.files, summary.downloaded_bytes) == (1, 0), summary
    await client.shutdown()


async def a_stored_capability_whose_pool_closes_is_asked_for_again():
    close = SETTINGS["close_pool"]
    rpc("anvil_impersonateAccount", close["from"])
    closed = rpc("eth_sendTransaction", close)
    while (receipt := rpc("eth_getTransactionReceipt", closed)) is None:
        await asyncio.sleep(0.1)
    assert receipt["status"] == "0x1", receipt

    backend = Backend()
    client = await open_client("rekey", backend)
    pull = client.pull(SMALL["uri"], str(SCRATCH / "closed" / "out"))
    # The sponsor has no other pool to issue from.
    await raises((decdn.ClientError.Token, decdn.ClientError.BadToken), pull.wait())
    assert len(backend.asked) == 1, backend.asked
    await client.shutdown()


def rpc(method, *params):
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    answer = post(SETTINGS["network"]["payment_rpc_url"], body)
    assert "error" not in answer, answer
    return answer["result"]


async def an_application_that_fails_to_get_a_token_hears_why():
    for name, error in [
        ("declared", decdn.TokenError.Failed("no captcha")),
        ("undeclared", RuntimeError("no captcha")),
    ]:
        client = await open_client(name, Failing(error))
        pull = client.pull(SMALL["uri"], str(SCRATCH / name / "out"))
        refused = await raises(decdn.ClientError.Token, pull.wait())
        assert "no captcha" in refused.reason, refused
        await client.shutdown()


async def main():
    # The client asks for tokens from a thread of its own.
    decdn.uniffi_set_default_event_loop(asyncio.get_running_loop())
    for part in [
        a_pull_cancelled_while_it_downloads_resumes,
        a_capability_that_runs_out_is_replaced_mid_pull,
        a_pull_cancelled_while_it_waits_for_a_token_resumes,
        a_bundle_downloads_whole_or_one_file_of_it,
        a_bundle_whose_capability_runs_out_goes_on_from_its_bytes,
        a_client_pays_no_more_than_its_limit,
        a_pull_of_what_is_there_downloads_nothing,
        a_pull_carries_the_namespace_of_its_uri,
        an_application_that_fails_to_get_a_token_hears_why,
        # Last: no pull is paid for after it.
        a_stored_capability_whose_pool_closes_is_asked_for_again,
    ]:
        print(part.__name__, flush=True)
        await asyncio.wait_for(part(), 90)


asyncio.run(main())
