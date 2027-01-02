import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "node:test";

import {
  ADDRESS,
  chain,
  ENTRY,
  KEY,
  nowhere,
  scratch,
  silent,
} from "./package.mjs";

const { addressOf, Client, DecdnError } = await import(ENTRY);

const URI = `decdn:${"0".repeat(64)}`;

const coded = (code, message) => (error) => {
  assert(error instanceof DecdnError, String(error));
  assert.equal(error.code, code);
  assert.match(error.message, message);
  assert.deepEqual(error.files, []);
  return true;
};
const invalid = (message) => coded("INVALID_ARGUMENT", message);

async function open(t, settings = {}) {
  const dir = scratch(t);
  const client = await Client.open({
    ...nowhere(join(dir, "client")),
    ...settings,
  });
  t.after(() => client.shutdown());
  return { client, dir };
}

test("a key has an address", () => {
  assert.equal(addressOf(KEY), ADDRESS);
  assert.throws(
    () => addressOf(KEY.subarray(1)),
    invalid(/^key: not a 32-byte/),
  );
  for (const key of ["0x07", [...KEY], KEY.buffer, new Uint16Array(16), null]) {
    assert.throws(() => addressOf(key), invalid(/^key: not a Uint8Array$/));
  }
});

test("a count is a whole number", async (t) => {
  const settings = nowhere(join(scratch(t), "client"));
  for (const name of [
    "governanceChainId",
    "paymentChainId",
    "maxRatePerMb",
    "minThroughputBps",
    "deposit",
  ]) {
    for (const value of [NaN, -1, 1.5, Infinity, 2 ** 53]) {
      await assert.rejects(
        Client.open({ ...settings, [name]: value }),
        invalid(new RegExp(`^${name}: .+ is not a whole number`)),
      );
    }
    // `null` must not pass for a setting left out, which takes its default.
    for (const value of ["1", null]) {
      await assert.rejects(
        Client.open({ ...settings, [name]: value }),
        invalid(new RegExp(name)),
      );
    }
  }
});

test("a price limit is a price a node can ask for", async (t) => {
  const settings = nowhere(join(scratch(t), "client"));
  for (const limit of [0, 1001]) {
    await assert.rejects(
      Client.open({ ...settings, maxRatePerMb: limit }),
      invalid(new RegExp(`^maxRatePerMb: ${limit} is not a price limit`)),
    );
  }
});

test("a speed target of 0 is refused", async (t) => {
  const settings = nowhere(join(scratch(t), "client"));
  await assert.rejects(
    Client.open({ ...settings, minThroughputBps: 0 }),
    invalid(
      /^minThroughputBps: 0 is not a speed; leave it out to keep a slow node$/,
    ),
  );
});

test("a setting that is missing or misspelt is named", async (t) => {
  const settings = nowhere(join(scratch(t), "client"));
  await assert.rejects(Client.open({}), invalid(/dataDir/));
  for (const config of [undefined, null, "client"]) {
    await assert.rejects(
      Client.open(config),
      invalid(/^config: not an object/),
    );
  }
  await assert.rejects(
    Client.open({ ...settings, maxRatePerMB: 1 }),
    invalid(/^maxRatePerMB: no such setting$/),
  );
  await assert.rejects(
    Client.open({ ...settings, paymentPool: "0x1" }),
    invalid(/^paymentPool: /),
  );
  await assert.rejects(
    Client.open({ ...settings, originAssignment: "0x1" }),
    invalid(/^originAssignment: /),
  );
  await assert.rejects(
    Client.open({ ...settings, relayUrls: ["nope"] }),
    invalid(/^relayUrls: /),
  );
});

test("each chain has its own settings", async (t) => {
  const [governance, payment] = [await chain(t, 1), await chain(t, 2)];
  const registry = `0x${"22".repeat(20)}`;
  const right = {
    governanceRpcUrl: governance.url,
    governanceChainId: 1,
    operatorRegistry: registry,
    paymentRpcUrl: payment.url,
    paymentChainId: 2,
  };
  for (const [wrong, message] of [
    [{ governanceChainId: 3 }, /governance.* 3 .* chain 1\b/s],
    [{ paymentChainId: 4 }, /pool.* 4 .* chain 2\b/s],
  ]) {
    const { client, dir } = await open(t, { ...right, ...wrong });
    const download = client.get(URI, join(dir, "out.bin"), {
      key: KEY,
      funds: "own",
    });
    await assert.rejects(download.wait(), coded("OTHER", message));
  }
  governance.asked.length = 0;
  const { client, dir } = await open(t, right);
  const download = client.get(URI, join(dir, "out.bin"), {
    key: KEY,
    funds: "own",
  });
  await assert.rejects(download.wait(), DecdnError);
  const called = governance.asked
    .filter(({ method }) => method === "eth_call")
    .map(({ params }) => params[0].to);
  assert(called.includes(registry), JSON.stringify(governance.asked));
});

test("nothing pays for a download that does not say what does", async (t) => {
  const { client, dir } = await open(t);
  const out = join(dir, "out.bin");
  for (const funds of [
    undefined,
    null,
    "",
    "Own",
    "dcap1:AAAA",
    {},
    { capability: undefined },
    { type: "Own" },
  ]) {
    assert.throws(
      () => client.get(URI, out, { key: KEY, funds }),
      invalid(/^funds: /),
    );
    assert.throws(
      () => client.stream(URI, { key: KEY, funds }),
      invalid(/^funds: /),
    );
  }
  assert.throws(
    () => client.get(URI, out, { key: KEY, funds: { capability: "dcap1:" } }),
    invalid(/^capability: /),
  );
});

test("an option that does nothing is refused", async (t) => {
  const { client, dir } = await open(t);
  const out = join(dir, "out.bin");
  const pays = { key: KEY, funds: "own" };
  const starts = {
    get: (options) => client.get(URI, out, options),
    stream: (options) => client.stream(URI, options),
  };
  for (const [name, start] of Object.entries(starts)) {
    // A `maxRatePerMb` here would limit nothing.
    for (const option of [
      "maxRatePerMb",
      "minThroughputBps",
      "deposit",
      "readahead",
    ]) {
      const message = new RegExp(`^${option}: no such option$`);
      assert.throws(() => start({ ...pays, [option]: 1 }), invalid(message));
      const defaults = Object.create({ [option]: 1 });
      assert.throws(
        () => start(Object.assign(defaults, pays)),
        invalid(message),
      );
    }
    for (const onRunningLow of ["x", {}, null]) {
      assert.throws(
        () => start({ ...pays, onRunningLow }),
        invalid(/^onRunningLow: not a function$/),
      );
    }
    assert.throws(
      () => start({ ...pays, key: "0x07" }),
      invalid(/^key: not a Uint8Array$/),
    );
    for (const options of [undefined, null, "own"]) {
      assert.throws(
        () => start(options),
        invalid(/^options: not an object/),
        name,
      );
    }
  }
  assert.throws(
    () => client.get(URI, out, { ...pays, readAhead: 1 }),
    invalid(/^readAhead: no such option$/),
  );
});

test("an argument of the wrong type is named", async (t) => {
  const { client, dir } = await open(t);
  const pays = { key: KEY, funds: "own" };
  assert.throws(
    () => client.get(5, join(dir, "out.bin"), pays),
    invalid(/^uri: not a string$/),
  );
  assert.throws(() => client.get(URI, 5, pays), invalid(/^out: not a string$/));
  assert.throws(
    () => client.stream(null, pays),
    invalid(/^uri: not a string$/),
  );
  assert.throws(
    () => client.stream(URI, { ...pays, readAhead: "1" }),
    invalid(/^readAhead: not a number$/),
  );
  const reader = client.stream(URI, pays);
  // As out of an HTTP header.
  await assert.rejects(reader.read("0", 1), invalid(/^offset: not a number$/));
  await assert.rejects(reader.read(0), invalid(/^maxBytes: not a number$/));
  for (const paid of [reader, client.get(URI, join(dir, "out.bin"), pays)]) {
    assert.throws(
      () => paid.swap("0x07", "dcap1:"),
      invalid(/^key: not a Uint8Array$/),
    );
    assert.throws(
      () => paid.swap(KEY, { capability: "dcap1:" }),
      invalid(/^capability: not a string$/),
    );
  }
  await reader.finish().catch(() => {});
});

test("a reader takes whole numbers, and a file", async (t) => {
  const { client } = await open(t);
  const pays = { key: KEY, funds: "own" };
  assert.throws(
    () => client.stream(URI, { ...pays, readAhead: NaN }),
    invalid(/^readAhead: /),
  );
  assert.throws(() => client.stream(`${URI}/`, pays), invalid(/^uri: /));
  const reader = client.stream(URI, pays);
  await assert.rejects(reader.read(-1, 1), invalid(/^offset: -1/));
  await assert.rejects(reader.read(0, 0.5), invalid(/^maxBytes: 0.5/));
  assert.deepEqual([...(await reader.read(0, 0))], []);
  // A count past the largest read is the largest read. One that wrapped around
  // to 0 would read nothing, which is how a file ends.
  await assert.rejects(reader.read(0, 2 ** 32), coded("OTHER", /./));
  await assert.rejects(reader.finish(), coded("OTHER", /./));
});

test("a read ends as its reader is cancelled", async (t) => {
  const rpc = await silent(t);
  const { client } = await open(t, {
    governanceRpcUrl: rpc.url,
    paymentRpcUrl: rpc.url,
  });
  const reader = client.stream(URI, { key: KEY, funds: "own" });
  const read = reader.read(0, 1);
  await rpc.asked;
  reader.cancel();
  await assert.rejects(read, coded("CANCELLED", /cancelled/));
  await reader.finish();
});

test("a data directory serves one client at a time", async (t) => {
  const { client, dir } = await open(t);
  const settings = nowhere(join(dir, "client"));
  await assert.rejects(Client.open(settings), coded("BUSY", /another client/));
  await client.shutdown();
  await (await Client.open(settings)).shutdown();
});

test("a client that is shut down starts nothing", async (t) => {
  const { client, dir } = await open(t);
  await client.shutdown();
  const download = client.get(URI, join(dir, "out.bin"), {
    key: KEY,
    funds: "own",
  });
  await assert.rejects(download.wait(), coded("CANCELLED", /cancelled/));
  assert.deepEqual(download.progress(), { received: 0 });
});
