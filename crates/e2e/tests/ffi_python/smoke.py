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

# The node charges 10 micro-USDC a MiB, so the first token runs out about half
# way through the large blob, and the second does not.
SHORT, AMPLE = 40, 5_000_000


class Backend(decdn.TokenSource):
    """Asks `decdn sponsor` for tokens, as an application's backend does."""

    def __init__(self, first=SHORT):
        self.first = first
        self.asked = []

    async def token(self, address):
        self.asked.append(address)
        cap = self.first if len(self.asked) == 1 else AMPLE
        return await asyncio.to_thread(self.issue, address, cap)

    @staticmethod
    def issue(address, cap):
        sponsor = SETTINGS["sponsor"]
        body = {"signer": address, "spending_cap": cap, "ttl_secs": 86_400}
        request = urllib.request.Request(
            f"{sponsor['url']}/v1/capabilities",
            data=json.dumps(body).encode(),
            headers={
                "authorization": f"Bearer {sponsor['token']}",
                "content-type": "application/json",
            },
        )
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)["token"]


class Stuck(Backend):
    """Never answers its second ask until told to."""

    def __init__(self):
        super().__init__()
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


async def open_client(name, tokens):
    config = decdn.ClientConfig(data_dir=str(SCRATCH / name / "client"), **SETTINGS["network"])
    return await decdn.SponsoredClient.open(config, tokens)


async def raises(error, awaitable):
    try:
        await awaitable
    except error as e:
        return e
    raise AssertionError(f"expected {error}")


def check_file(path, blob):
    assert path.read_bytes() == Path(blob["path"]).read_bytes(), f"{path} is wrong"


async def a_capability_that_runs_out_is_replaced_mid_pull():
    out = SCRATCH / "rekey" / "out"
    size = Path(LARGE["path"]).stat().st_size
    backend = Backend()
    client = await open_client("rekey", backend)
    pull = client.pull(LARGE["uri"], str(out), "large.bin")
    summary = await pull.wait()
    check_file(out / "large.bin", LARGE)
    # One capability, and one more for a new key.
    assert len(backend.asked) == 2, backend.asked
    assert len(set(backend.asked)) == 2, backend.asked
    # The second went on from the bytes the first paid for.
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


async def a_cancelled_pull_resumes():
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

    backend.answer = True
    summary = await client.pull(LARGE["uri"], str(out), "large.bin").wait()
    check_file(out / "large.bin", LARGE)
    assert summary.resumed_bytes > 0, summary
    # The ask the cancel interrupted is repeated, for the same key.
    first, interrupted, repeated = backend.asked
    assert first != interrupted == repeated, backend.asked
    await client.shutdown()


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
    await a_capability_that_runs_out_is_replaced_mid_pull()
    await a_cancelled_pull_resumes()
    await an_application_that_fails_to_get_a_token_hears_why()


asyncio.run(main())
