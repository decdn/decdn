// How a process that uses the package ends.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { join } from "node:path";
import { test } from "node:test";

import { ENTRY, KEY, nowhere, scratch } from "./package.mjs";

/** Runs `code` in a process of its own, which must end without help. `client`
 * is an open client in it, and `get()` starts a download that fails. */
function runs(t, code, { status = 0, args = [] } = {}) {
  const dir = scratch(t);
  const settings = JSON.stringify(nowhere(join(dir, "client")));
  const ran = spawnSync(
    process.execPath,
    [
      ...args,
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

test("an open reader with a listener does not keep a process up", (t) => {
  runs(
    t,
    `
      // Its RPC endpoint never answers, so the reader is not done with its
      // listener as the process ends.
      const { createServer } = await import("node:net");
      const { once } = await import("node:events");
      const rpc = createServer((socket) => socket.unref()).listen(0, "127.0.0.1");
      await once(rpc, "listening");
      const url = "http://127.0.0.1:" + rpc.address().port;
      const asked = once(rpc, "connection");
      const waiting = await Client.open({
        ...${settings(t)},
        governanceRpcUrl: url,
        paymentRpcUrl: url,
      });
      globalThis.reader = waiting.stream(uri, { ...pays, onRunningLow() {} });
      await asked;
      rpc.unref();
    `,
  );
});

test("a process can exit with a client open", (t) => {
  runs(t, "process.exit(3)", { status: 3 });
});

test("a process can exit with a download and a read under way", (t) => {
  runs(
    t,
    `
      get();
      client.stream(uri, pays).read(0, 1).catch(() => {});
      setTimeout(() => process.exit(3), 50);
    `,
    { status: 3 },
  );
});

// The exit handlers of the C library take down what the threads of a client
// use, so one that still runs then can abort the process. That is rare: these
// look for the threads.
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
  const gone = () => {
    // The kernel lists a thread for a moment after it ended.
    const until = Date.now() + 500;
    while (threads() > 0 && Date.now() < until);
    return threads() === 0;
  };
`;
const linux = { skip: process.platform !== "linux" };

for (const [how, end, status] of [
  ["ends", "", 0],
  ["exits", "process.exit(3)", 3],
  ["fails", "setTimeout(() => { throw new Error('a fault') })", 1],
]) {
  test(`a process that ${how} stops its clients first`, linux, (t) => {
    const ran = runs(
      t,
      `
        ${THREADS}
        if (threads() === 0) throw new Error("no thread of that name");
        process.on("exit", () => console.log(gone() ? "gone" : "running"));
        get();
        client.stream(uri, pays).read(0, 1).catch(() => {});
        ${end}
      `,
      { status },
    );
    assert.equal(ran.stdout, "gone\n");
  });
}

test("a worker thread stops its own clients as it ends", linux, (t) => {
  const ran = runs(
    t,
    `
      ${THREADS}
      const { once } = await import("node:events");
      const { Worker } = await import("node:worker_threads");
      const worker = new Worker(
        \`
          const { parentPort, workerData } = process.getBuiltinModule("node:worker_threads");
          import(workerData.entry)
            .then(({ Client }) => Client.open(workerData.settings))
            .then(() => parentPort.postMessage("open"));
          setInterval(() => {}, 1000);
        \`,
        { eval: true, workerData: { entry: ${JSON.stringify(ENTRY)}, settings: ${settings(t)} } },
      );
      await once(worker, "message");
      const both = threads();
      await worker.terminate();
      // The kernel lists a thread for a moment after it ended.
      await new Promise((resolve) => setTimeout(resolve, 5));
      console.log(both, threads());
    `,
  );
  assert.equal(ran.stdout, "2 1\n");
});

test("a download that fails with nobody waiting does not end the process", (t) => {
  const ran = runs(
    t,
    `
      const download = get();
      await new Promise((resolve) => setTimeout(resolve, 100));
      process.on("exit", () => console.log("exits"));
    `,
  );
  assert.equal(ran.stdout, "exits\n");
  assert.equal(ran.stderr, "");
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
