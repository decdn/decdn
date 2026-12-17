// Loads an installed `@decdn/client`, opens a client, starts a download that
// fails, and shuts the client down. Then a process of its own exits with a
// download under way.
//
// addons.yml copies this beside the node_modules of each platform and runs it
// there. It needs no network: the client's RPC endpoint is on this machine.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { addressOf, Client, DecdnError } from "@decdn/client";

const key = new Uint8Array(32).fill(7);
const uri = `decdn:${"0".repeat(64)}`;

/** Opens a client in `dir` whose RPC endpoint is `url`. */
function open(dir, url) {
  const contract = `0x${"11".repeat(20)}`;
  return Client.open({
    dataDir: join(dir, "client"),
    governanceRpcUrl: url,
    governanceChainId: 1,
    operatorRegistry: contract,
    paymentRpcUrl: url,
    paymentChainId: 1,
    paymentPool: contract,
  });
}

/** Exits with 3 while a download waits for an endpoint that never answers. */
async function exitBusy(dir) {
  const rpc = createServer(() => {}).listen(0, "127.0.0.1");
  await once(rpc, "listening");
  const asked = once(rpc, "connection");
  const client = await open(dir, `http://127.0.0.1:${rpc.address().port}`);
  client.get(uri, join(dir, "out.bin"), { key, funds: "own" });
  await asked;
  process.exit(3);
}

/** Runs `check` with a new directory, which goes once it succeeds. After a
 * failure, removing a file still in use would hide the error on Windows. */
async function scratch(check) {
  const dir = mkdtempSync(join(tmpdir(), "decdn-"));
  await check(dir);
  rmSync(dir, { recursive: true, force: true, maxRetries: 10 });
}

if (process.argv[2] === "exit") await exitBusy(process.argv[3]);

assert.equal(addressOf(key), "0x4a62316623ad457F02cDC5D997deD67a383EC569");

await scratch(async (dir) => {
  const client = await open(dir, "http://127.0.0.1:9");
  const download = client.get(uri, join(dir, "out.bin"), { key, funds: "own" });
  await assert.rejects(download.wait(), (error) => {
    assert(error instanceof DecdnError);
    // Nothing listens there. A client that broke fails in another way.
    assert.match(error.message, /eth_chainId/);
    return true;
  });
  await client.shutdown();
});

await scratch((dir) => {
  const script = fileURLToPath(import.meta.url);
  const ran = spawnSync(process.execPath, [script, "exit", dir], {
    encoding: "utf8",
    timeout: 60_000,
  });
  assert.equal(ran.status, 3, `${ran.signal} ${ran.error} ${ran.stderr}`);
});

console.log(
  `@decdn/client works on ${process.platform}-${process.arch}: a client opens, ` +
    "a download fails as it should, and a process exits with one under way",
);
