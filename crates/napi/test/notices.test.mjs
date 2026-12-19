import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "node:test";
import { pathToFileURL } from "node:url";

import { PACKAGES } from "./package.mjs";

const { notices } = await import(
  pathToFileURL(join(PACKAGES, "client/dist/notices.js")).href
);

const CLOSED = `0x${"c1".repeat(32)}`;
const OPENED = `0x${"0e".repeat(32)}`;

/** The warnings of the process as `body` runs. */
async function warnings(body) {
  const heard = [];
  const hear = (warning) => heard.push(warning);
  process.on("warning", hear);
  try {
    body();
    // The process emits a warning on the next tick.
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    process.off("warning", hear);
  }
  return heard;
}

test("a replaced pool is a warning that names both pools", async () => {
  const [warning, ...rest] = await warnings(() =>
    notices("the download of decdn:x")({
      type: "PoolReplaced",
      closed: CLOSED,
      opened: OPENED,
    }),
  );
  assert.deepEqual(rest, []);
  assert.equal(warning.name, "DecdnWarning");
  assert.equal(warning.code, "POOL_REPLACED");
  assert.match(warning.message, /^the download of decdn:x /);
  assert.ok(warning.message.includes(CLOSED), warning.message);
  assert.ok(warning.message.includes(OPENED), warning.message);
  assert.ok(warning.detail.includes(CLOSED), warning.detail);
});

test("a fault that does not end the download is a warning with no code", async () => {
  const [warning, ...rest] = await warnings(() =>
    notices("the reader of decdn:x")({
      type: "Warning",
      message: "the manifest cache cannot be written",
    }),
  );
  assert.deepEqual(rest, []);
  assert.equal(warning.name, "DecdnWarning");
  assert.equal(warning.code, undefined);
  assert.equal(
    warning.message,
    "the reader of decdn:x met a fault: the manifest cache cannot be written",
  );
});

test("a notice of an unknown kind is a warning, not a throw", async () => {
  const [warning, ...rest] = await warnings(() =>
    notices("the download of decdn:x")({ type: "Later", detail: 1 }),
  );
  assert.deepEqual(rest, []);
  assert.equal(warning.name, "DecdnWarning");
  assert.equal(warning.code, undefined);
  assert.match(warning.message, /^the download of decdn:x tells .*"Later"/);
});
