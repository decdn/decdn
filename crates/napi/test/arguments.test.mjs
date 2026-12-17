import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "node:test";

import { ADDRESS, ENTRY, KEY, nowhere, scratch } from "./package.mjs";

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

async function open(t) {
  const dir = scratch(t);
  const client = await Client.open(nowhere(join(dir, "client")));
  t.after(() => client.shutdown());
  return { client, dir };
}

test("a key has an address", () => {
  assert.equal(addressOf(KEY), ADDRESS);
  assert.throws(
    () => addressOf(KEY.subarray(1)),
    invalid(/^key: not a 32-byte/),
  );
  assert.throws(() => addressOf("0x07"), invalid(/./));
});

test("a count is a whole number", async (t) => {
  const settings = nowhere(join(scratch(t), "client"));
  for (const name of [
    "governanceChainId",
    "paymentChainId",
    "maxRatePerMb",
    "deposit",
  ]) {
    for (const value of [NaN, -1, 1.5, Infinity, 2 ** 53]) {
      await assert.rejects(
        Client.open({ ...settings, [name]: value }),
        invalid(new RegExp(`^${name}: .+ is not a whole number`)),
      );
    }
    // `null` must not pass for a setting left out: no `maxRatePerMb` is no limit.
    for (const value of ["1", null]) {
      await assert.rejects(
        Client.open({ ...settings, [name]: value }),
        invalid(new RegExp(name)),
      );
    }
  }
});

test("a setting that is missing or misspelt is named", async (t) => {
  const settings = nowhere(join(scratch(t), "client"));
  await assert.rejects(Client.open({}), invalid(/dataDir/));
  await assert.rejects(
    Client.open({ ...settings, maxRatePerMB: 1 }),
    invalid(/^maxRatePerMB: no such setting$/),
  );
  await assert.rejects(
    Client.open({ ...settings, paymentPool: "0x1" }),
    invalid(/^payment_pool: /),
  );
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
  // A count past the largest read is the largest read, and 0 reads nothing.
  assert.deepEqual([...(await reader.read(0, 0))], []);
  reader.cancel();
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
