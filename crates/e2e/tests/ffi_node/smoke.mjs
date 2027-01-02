// An application that downloads and streams through the @decdn/client package.
//
// `ffi_node.rs` runs it against a local chain and node, with its settings as
// one JSON argument. What the client does is the Python journey's to prove
// (`ffi_python/smoke.py`): this one proves that it reaches JavaScript.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

import { addressOf, Client, DecdnError } from "@decdn/client";

const SETTINGS = JSON.parse(process.argv.at(-1));
const SCRATCH = SETTINGS.scratch;
const { small: SMALL, large: LARGE } = SETTINGS.blobs;
const BUNDLE = SETTINGS.bundle;
const MIB = 1 << 20;
/** What the node charges for a MiB, in micro-USDC. */
const RATE = 10;

/** A key that pays. Its `short` capability runs out a few MiB into the large
 * blob, and its `ample` one does not. */
function payer(name) {
  const { key, address, short, ample } = SETTINGS.keys[name];
  return {
    key: new Uint8Array(Buffer.from(key.replace(/^0x/, ""), "hex")),
    address,
    short: { capability: short },
    ample: { capability: ample },
  };
}

const MAIN = payer("main");
const PAID = { key: MAIN.key, funds: MAIN.ample };

function open(dir = "client", settings = {}) {
  const { network } = SETTINGS;
  return Client.open({
    dataDir: join(SCRATCH, dir),
    governanceRpcUrl: network.governance_rpc_url,
    governanceChainId: network.governance_chain_id,
    operatorRegistry: network.operator_registry,
    paymentRpcUrl: network.payment_rpc_url,
    paymentChainId: network.payment_chain_id,
    paymentPool: network.payment_pool,
    deposit: network.deposit,
    ...settings,
  });
}

async function fails(code, promise) {
  try {
    await promise;
  } catch (error) {
    assert(error instanceof DecdnError, String(error));
    assert.equal(error.code, code, error.message);
    return error;
  }
  assert.fail(`expected ${code}`);
}

const content = (blob) => readFileSync(blob.path);

function checkFile(path, blob) {
  // Not `deepEqual`: its message would print the file.
  assert(readFileSync(path).equals(content(blob)), `${path} is wrong`);
}

/** The `DecdnWarning`s the process emits as `body` runs. */
async function warnedDuring(body) {
  const heard = [];
  const hear = (warning) => {
    if (warning.name === "DecdnWarning") heard.push(warning);
  };
  process.on("warning", hear);
  try {
    await body();
    // The process emits a warning on the next tick.
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    process.off("warning", hear);
  }
  return heard;
}

/** Download `blob` to `out`, paid by `key`'s own pool, once the node sees the
 * pool. */
async function paysForItself(client, key, blob, out) {
  for (;;) {
    try {
      await client.get(blob.uri, out, { key, funds: "own" }).wait();
      return;
    } catch (error) {
      // The node takes a while to see a new pool.
      if (error.code !== "OWN_FUNDS") throw error;
      await sleep(1000);
    }
  }
}

/** Send `transaction` as its `from`, and wait until it mines. */
async function sendsAndMines(transaction) {
  await rpc("anvil_impersonateAccount", transaction.from);
  const sent = await rpc("eth_sendTransaction", transaction);
  for (;;) {
    const receipt = await rpc("eth_getTransactionReceipt", sent);
    if (receipt !== null) {
      assert.equal(receipt.status, "0x1", JSON.stringify(receipt));
      return;
    }
    await sleep(100);
  }
}

async function rpc(method, ...params) {
  const response = await fetch(SETTINGS.network.payment_rpc_url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
  });
  const answer = await response.json();
  assert(!("error" in answer), JSON.stringify(answer));
  return answer.result;
}

/** The bytes of `reader` from `offset` to `end`. */
async function readAll(reader, offset, end) {
  const parts = [];
  while (offset < end) {
    const part = await reader.read(offset, Math.min(end - offset, MIB));
    assert(part.length > 0, `no byte at ${offset} of ${end}`);
    parts.push(part);
    offset += part.length;
  }
  return Buffer.concat(parts);
}

const PARTS = {
  async "a blob downloads to a file"(client) {
    const out = join(SCRATCH, "blob/small.bin");
    const download = client.get(SMALL.uri, out, PAID);
    assert.equal(await download.wait(), undefined);
    checkFile(out, SMALL);
    const size = content(SMALL).length;
    assert.deepEqual(download.progress(), { received: size, total: size });
    // Its end can be asked for again.
    await download.wait();
  },

  async "a bundle downloads whole, or one file of it"(client) {
    const [whole, one] = [join(SCRATCH, "whole"), join(SCRATCH, "one")];
    await client.get(BUNDLE.uri, whole, PAID).wait();
    checkFile(join(whole, "a/small.bin"), SMALL);
    checkFile(join(whole, "large.bin"), LARGE);
    await client.get(`${BUNDLE.uri}a/small.bin`, one, PAID).wait();
    checkFile(join(one, "a/small.bin"), SMALL);
    assert(!existsSync(join(one, "large.bin")));
  },

  async "a file that fails is named"(client) {
    const out = join(SCRATCH, "failed");
    mkdirSync(out);
    // A directory cannot be where a file is.
    writeFileSync(join(out, "a"), "");
    const error = await fails(
      "FILES",
      client.get(BUNDLE.uri, out, PAID).wait(),
    );
    assert.deepEqual(
      error.files.map((file) => file.path),
      ["a/small.bin"],
    );
    assert(error.files[0].reason, "no reason");
    // Nobody waits for this one.
    const warned = new Promise((resolve) => process.once("warning", resolve));
    client.get(BUNDLE.uri, out, PAID);
    const warning = await warned;
    assert.equal(warning.code, "FILES");
    assert(warning.message.includes(BUNDLE.uri), warning.message);
    assert.match(warning.detail, /^a\/small\.bin: ./);
    checkFile(join(out, "large.bin"), LARGE);
  },

  async "a cancelled download resumes"(client) {
    const out = join(SCRATCH, "cancel/large.bin");
    const download = client.get(LARGE.uri, out, PAID);
    while (download.progress().received < MIB) await sleep(1);
    download.cancel();
    await fails("CANCELLED", download.wait());
    assert(!existsSync(out));
    await client.get(LARGE.uri, out, PAID).wait();
    checkFile(out, LARGE);
  },

  async "a capability that runs low is raised"(client) {
    const out = join(SCRATCH, "raised.bin");
    const { key, short, ample } = payer("raised");
    const events = [];
    const download = client.get(LARGE.uri, out, {
      key,
      funds: short,
      async onRunningLow(event) {
        events.push(event);
        // A backend takes a while.
        await sleep(500);
        download.swap(key, ample.capability);
      },
    });
    await download.wait();
    checkFile(out, LARGE);
    assert.equal(events.length, 1);
    const [{ headroom, projectedNeed, expiresAt }] = events;
    assert(headroom < projectedNeed, `${headroom} of ${projectedNeed}`);
    assert(expiresAt > Date.now() / 1000, `${expiresAt}`);
    await fails("OTHER", (async () => download.swap(key, ample.capability))());
  },

  async "a listener that fails is a warning"(client) {
    const { key, short, ample } = payer("waiting");
    const out = join(SCRATCH, "waiting.bin");
    for (const onRunningLow of [
      async () => Promise.reject(new Error("no backend")),
      // It has no text of its own.
      async () =>
        Promise.reject(
          Object.assign(Object.create(null), { why: "no backend" }),
        ),
      () => {
        throw new Error("no backend");
      },
    ]) {
      const warned = new Promise((resolve) => process.once("warning", resolve));
      const download = client.get(LARGE.uri, out, {
        key,
        funds: short,
        onRunningLow,
      });
      const warning = await warned;
      assert.equal(warning.name, "DecdnWarning");
      assert.match(warning.message, /no backend/);
      download.cancel();
      await fails("CANCELLED", download.wait());
    }
    await client.get(LARGE.uri, out, { key, funds: ample }).wait();
    checkFile(out, LARGE);
  },

  async "a key pays for itself"(client) {
    for (const name of ["own", "gasless"]) {
      const { key, address } = payer(name);
      // A path each: a file that is there already costs nothing.
      const out = join(SCRATCH, `${name}.bin`);
      assert.equal(addressOf(key), address);
      if (name === "gasless") {
        const unpaid = client.get(SMALL.uri, out, { key, funds: "own" });
        await fails("OWN_FUNDS", unpaid.wait());
        await rpc(
          "anvil_setBalance",
          address,
          `0x${(10n ** 18n).toString(16)}`,
        );
      }
      for (;;) {
        const download = client.get(SMALL.uri, out, { key, funds: "own" });
        try {
          await download.wait();
          checkFile(out, SMALL);
          assert.throws(() => download.swap(MAIN.key, MAIN.ample.capability), {
            code: "INVALID_ARGUMENT",
          });
          break;
        } catch (error) {
          // The node takes a while to see the new pool.
          if (error.code !== "OWN_FUNDS") throw error;
          await sleep(1000);
        }
      }
    }
  },

  async "a closed pool of the key is replaced, and the process told"(client) {
    const { closer, blobs } = SETTINGS;
    const { key } = payer("closer");
    const out = join(SCRATCH, "closer");
    const before = await warnedDuring(() =>
      paysForItself(client, key, blobs.before_close, join(out, "before.bin")),
    );
    assert.deepEqual(
      before.filter((warning) => warning.code === "POOL_REPLACED"),
      [],
    );
    await sendsAndMines(closer.close);
    const after = await warnedDuring(() =>
      paysForItself(client, key, blobs.after_close, join(out, "after.bin")),
    );
    checkFile(join(out, "after.bin"), blobs.after_close);
    const replaced = after.filter((warning) => warning.code === "POOL_REPLACED");
    assert.equal(replaced.length, 1, replaced.map((w) => w.message).join("\n"));
    const [{ message, detail }] = replaced;
    // The closed pool comes first, and is the one to reclaim.
    const closed = message.indexOf(closer.first);
    const opened = message.indexOf(closer.second);
    assert(closed >= 0 && opened > closed, message);
    assert(detail.includes(closer.first), detail);
  },

  async "a size its bundle gets wrong is a warning"(client) {
    const out = join(SCRATCH, "sized");
    const warned = await warnedDuring(() =>
      client.get(SETTINGS.sized_bundle.uri, out, PAID).wait(),
    );
    checkFile(join(out, "small.bin"), SMALL);
    assert(
      warned.some(
        (warning) =>
          warning.code === undefined &&
          warning.message.includes("manifest says 7 bytes"),
      ),
      warned.map((warning) => warning.message).join("\n"),
    );
  },

  async "a reader reads anywhere"(client) {
    const blob = content(LARGE);
    const { key, ample } = payer("reader");
    const reader = client.stream(LARGE.uri, {
      key,
      funds: ample,
      readAhead: 2 * MIB,
    });
    const size = await reader.size();
    assert.equal(size, blob.length);
    for (const [offset, end] of [
      [0, 3 * MIB],
      [size - 100_000, size],
      [5, 1000],
    ]) {
      const part = await readAll(reader, offset, end);
      assert(part.equals(blob.subarray(offset, end)), `${offset} to ${end}`);
    }
    assert.equal((await reader.read(size, 10)).length, 0);
    const part = await reader.read(0, 10);
    // `slice` of a `Buffer` is no copy.
    assert.equal(Object.getPrototypeOf(part), Uint8Array.prototype);
    await reader.finish();
    await fails("CANCELLED", reader.size());
  },

  async "a reader's capability that runs low is raised"(client) {
    const { key, short, ample } = payer("streamed");
    let heard = 0;
    const reader = client.stream(LARGE.uri, {
      key,
      funds: short,
      onRunningLow() {
        heard += 1;
        reader.swap(key, ample.capability);
      },
    });
    const blob = content(LARGE);
    assert((await readAll(reader, 0, blob.length)).equals(blob));
    assert.equal(heard, 1);
    await reader.finish();
  },

  async "a swap takes no key that pays for another download"(client) {
    const { key, ample } = payer("seeker");
    const other = payer("late");
    const [one, two] = [
      client.stream(LARGE.uri, { key, funds: ample }),
      client.stream(LARGE.uri, { key: other.key, funds: other.ample }),
    ];
    await Promise.all([one.read(0, 1), two.read(0, 1)]);
    await fails(
      "KEY_IN_USE",
      (async () => one.swap(other.key, other.ample.capability))(),
    );
    await Promise.all([one.finish(), two.finish()]);
  },

  async "a download that nothing holds on to goes on"(client) {
    const out = join(SCRATCH, "dropped.bin");
    client.get(LARGE.uri, out, PAID);
    const until = Date.now() + 50_000;
    while (!existsSync(out)) {
      assert(Date.now() < until, "it was cancelled");
      globalThis.gc();
      await sleep(10);
    }
    // It is in place once it is whole.
    checkFile(out, LARGE);
  },

  async "a process stays up until its download ends"() {
    const out = join(SCRATCH, "alone.bin");
    const child = spawn(
      process.execPath,
      [process.argv[1], "alone", process.argv.at(-1)],
      { stdio: "inherit" },
    );
    const status = await new Promise((resolve) => child.on("exit", resolve));
    assert.equal(status, 0);
    checkFile(out, LARGE);
  },

  async "a client pays no more than its limit"() {
    const { key, ample } = payer("waiting");
    const pays = { key, funds: ample };
    const dear = await open("limit", { maxRatePerMb: RATE - 1 });
    const unpaid = dear.get(SMALL.uri, join(SCRATCH, "dear.bin"), pays);
    const { message } = await fails("PRICE_LIMIT", unpaid.wait());
    assert(message.includes(`is ${RATE} micro-USDC per MB`), message);
    assert(message.includes(`maxRatePerMb is ${RATE - 1}`), message);
    assert(!message.includes("max_rate_per_mb"), message);
    assert.equal(unpaid.progress().received, 0);
    await dear.shutdown();
    const client = await open("limit", {
      maxRatePerMb: RATE,
      minThroughputBps: 1,
    });
    const out = join(SCRATCH, "cheap.bin");
    await client.get(SMALL.uri, out, pays).wait();
    checkFile(out, SMALL);
    await client.shutdown();
  },

  // Last: the publisher pays for nothing after it.
  async "a closed pool is the publisher's to fix"(client) {
    await sendsAndMines(SETTINGS.close_pool);
    // The node takes a while to see it.
    for (let attempt = 0; ; attempt += 1) {
      const out = join(SCRATCH, `closed/${attempt}.bin`);
      try {
        await client.get(SMALL.uri, out, PAID).wait();
      } catch (error) {
        assert.equal(error.code, "PUBLISHER_POOL", error.message);
        return;
      }
      await sleep(500);
    }
  },
};

/** A process that starts a download, and ends with nothing left to run. */
async function alone() {
  const { key, ample } = payer("replaced");
  const client = await open("alone");
  client.get(LARGE.uri, join(SCRATCH, "alone.bin"), { key, funds: ample });
}

async function journey() {
  const client = await open();
  try {
    for (const [name, part] of Object.entries(PARTS)) {
      const started = performance.now();
      console.log(name);
      const late = new AbortController();
      await Promise.race([
        part(client),
        sleep(60_000, undefined, { signal: late.signal }).then(() =>
          assert.fail(`${name}: no end after a minute`),
        ),
      ]);
      late.abort();
      const seconds = (performance.now() - started) / 1000;
      console.log(`  ${seconds.toFixed(1)} s`);
    }
  } finally {
    await client.shutdown();
  }
  // Another client can have the directory now.
  await (await open()).shutdown();
}

await (process.argv[2] === "alone" ? alone() : journey());
