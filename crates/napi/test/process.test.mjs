// How a process that uses the package ends.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { join } from "node:path";
import { test } from "node:test";

import { ENTRY, KEY, nowhere, scratch } from "./package.mjs";

/** Runs `code` in a process of its own, which must end without help. `client`
 * is an open client in it, and `get()` starts a download that fails. */
function runs(t, code, { status = 0 } = {}) {
  const dir = scratch(t);
  const settings = JSON.stringify(nowhere(join(dir, "client")));
  const ran = spawnSync(
    process.execPath,
    [
      "--input-type=module",
      "--eval",
      `
        const { Client } = await import(${JSON.stringify(ENTRY)});
        const key = Uint8Array.from(${JSON.stringify([...KEY])});
        const uri = "decdn:" + "0".repeat(64);
        const pays = { key, funds: "own" };
        const get = () =>
          client.get(uri, ${JSON.stringify(join(dir, "out.bin"))}, pays);
        const client = await Client.open(${settings});
        ${code}
      `,
    ],
    // Shorter than the 30 s after which an unanswered RPC request fails: that
    // would let go of what kept the process up.
    { encoding: "utf8", timeout: 20_000 },
  );
  assert.equal(ran.signal, null, ran.stderr);
  assert.equal(ran.status, status, ran.stderr);
  return ran;
}

test("an open client does not keep a process up", (t) => {
  runs(t, "");
});

/** Opens the client `waiting`, whose RPC endpoint never answers: what it starts
 * is under way until it is stopped. `asked()` waits until something is. */
const waiting = (t) => `
  const { createServer } = await import("node:net");
  const { once } = await import("node:events");
  const rpc = createServer((socket) => socket.unref()).listen(0, "127.0.0.1");
  await once(rpc, "listening");
  const url = "http://127.0.0.1:" + rpc.address().port;
  const connection = once(rpc, "connection");
  const asked = async () => {
    await connection;
    rpc.unref();
  };
  const waiting = await Client.open({
    ...${settings(t)},
    governanceRpcUrl: url,
    paymentRpcUrl: url,
  });
`;

/** Starts a download and a read of `waiting`, and waits until they are under
 * way. Of one key, the second would wait for the first. */
const busy = (t) => `
  ${waiting(t)}
  let over = 0;
  const ended = () => { over += 1; };
  const other = { ...pays, key: key.map((byte) => byte + 1) };
  waiting.get(uri, ${JSON.stringify(join(scratch(t), "out.bin"))}, pays)
    .wait().then(ended, ended);
  waiting.stream(uri, other).read(0, 1).then(ended, ended);
  await asked();
  if (over !== 0) throw new Error("nothing is under way");
`;

/** Opens a reader of `waiting` that is under way, with no read that waits: a
 * process stays up for a download or a read. */
const reading = (t) => `
  ${waiting(t)}
  globalThis.reader = waiting.stream(uri, { ...pays, onRunningLow() {} });
  await asked();
`;

test("an open reader with a listener does not keep a process up", (t) => {
  runs(t, reading(t));
});

test("a process can exit with a client open", (t) => {
  runs(t, "process.exit(3)", { status: 3 });
});

test("a process can exit with a download and a read under way", (t) => {
  runs(t, `${busy(t)} process.exit(3);`, { status: 3 });
});

// The exit handlers of the C library take down what the threads of a client
// use, so one that still runs then can abort the process. That is rare: these
// look for the threads. A client has one of its own, and those of its runtime.
const THREADS = `
  const { readdirSync, readFileSync } = await import("node:fs");
  const threads = () =>
    readdirSync("/proc/self/task").filter((id) => {
      try {
        const name = readFileSync("/proc/self/task/" + id + "/comm", "utf8");
        return name === "decdn-client\\n";
      } catch {
        return false; // It ended.
      }
    }).length;
  // A thread has no name until it first runs, and the kernel lists one for a
  // moment after it ended.
  const until = (holds) => {
    const late = Date.now() + 5000;
    while (!holds() && Date.now() < late);
    return holds();
  };
`;
const linux = { skip: process.platform !== "linux" };

for (const [how, work, end, status] of [
  ["ends", reading, "", 0],
  ["exits", busy, "process.exit(3)", 3],
  ["fails", busy, "setTimeout(() => { throw new Error('a fault') })", 1],
]) {
  test(`a process that ${how} stops its clients first`, linux, (t) => {
    const ran = runs(
      t,
      `
        ${THREADS}
        ${work(t)}
        // More than one each: their runtimes have threads too.
        if (!until(() => threads() > 2)) throw new Error("no such threads");
        process.on("exit", () => console.log(until(() => threads() === 0)));
        ${end}
      `,
      { status },
    );
    assert.equal(ran.stdout, "true\n");
  });
}

test("a worker thread stops its own clients as it ends", linux, (t) => {
  const ran = runs(
    t,
    `
      ${THREADS}
      ${waiting(t)}
      const { Worker } = await import("node:worker_threads");
      // It is terminated with a download under way.
      const worker = new Worker(
        \`
          const { workerData } = process.getBuiltinModule("node:worker_threads");
          const { entry, settings, uri, out, pays } = workerData;
          import(entry)
            .then(({ Client }) => Client.open(settings))
            .then((client) => client.get(uri, out, pays).wait());
        \`,
        {
          eval: true,
          workerData: {
            entry: ${JSON.stringify(ENTRY)},
            settings: { ...${settings(t)}, governanceRpcUrl: url, paymentRpcUrl: url },
            uri,
            out: ${JSON.stringify(join(scratch(t), "out.bin"))},
            pays,
          },
        },
      );
      await asked();
      await worker.terminate();
      // The client of the main thread goes on: its download is not cancelled.
      await get().wait().catch((error) => console.log(error.code));
      await Promise.all([client.shutdown(), waiting.shutdown()]);
      console.log(until(() => threads() === 0));
    `,
  );
  assert.equal(ran.stdout, "OTHER\ntrue\n");
});

test("a download that fails with nobody waiting is a warning", (t) => {
  // As if `get` gave a promise.
  const ran = runs(t, "await get(); console.log('goes on');");
  assert.equal(ran.stdout, "goes on\n");
  assert.match(
    ran.stderr,
    /\[OTHER\] DecdnWarning: the download of decdn:0+ failed: ./,
  );
});

test("a download that fails before its wait() can still be waited for", (t) => {
  const ran = runs(
    t,
    `
      const download = get();
      await new Promise((resolve) => process.once("warning", resolve));
      await download.wait().catch((error) => console.log(error.code));
    `,
  );
  assert.equal(ran.stdout, "OTHER\n");
});

test("a wait() that nobody awaits fails as any promise does", (t) => {
  const ran = runs(t, "get().wait();", { status: 1 });
  assert.match(ran.stderr, /DecdnError/);
  assert.doesNotMatch(ran.stderr, /DecdnWarning/);
});

test("a download whose end is known or wanted gives no warning", (t) => {
  for (const code of [
    "await get().wait().catch(() => {});",
    `${waiting(t)} waiting.get(uri, "out.bin", pays).cancel(); rpc.unref();`,
    `${waiting(t)} waiting.get(uri, "out.bin", pays); await waiting.shutdown(); rpc.unref();`,
    `${busy(t)} process.exit();`,
  ]) {
    assert.equal(runs(t, code).stderr, "", code);
  }
});

test("a client of a worker thread ends with it", (t) => {
  runs(
    t,
    `
      await client.shutdown();
      const { Worker } = await import("node:worker_threads");
      const worker = new Worker(
        \`
          const { workerData } = process.getBuiltinModule("node:worker_threads");
          import(workerData.entry).then(({ Client }) => Client.open(workerData.settings));
        \`,
        { eval: true, workerData: { entry: ${JSON.stringify(ENTRY)}, settings: ${settings(t)} } },
      );
      const code = await new Promise((resolve, reject) => {
        worker.on("exit", resolve);
        worker.on("error", reject);
      });
      if (code !== 0) process.exit(4);
    `,
  );
});

function settings(t) {
  return JSON.stringify(nowhere(join(scratch(t), "worker")));
}
