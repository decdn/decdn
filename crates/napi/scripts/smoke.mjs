// Loads an installed `@decdn/client`, then opens a client and shuts it down.
//
// addons.yml copies this beside the node_modules of each platform and runs it
// there. It needs no network: a client that downloads nothing dials nothing.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { addressOf, Client } from "@decdn/client";

assert.equal(
  addressOf(new Uint8Array(32).fill(7)),
  "0x4a62316623ad457F02cDC5D997deD67a383EC569",
);
const url = "http://127.0.0.1:9";
const contract = `0x${"11".repeat(20)}`;
const dataDir = mkdtempSync(join(tmpdir(), "decdn-"));
try {
  const client = await Client.open({
    dataDir,
    governanceRpcUrl: url,
    governanceChainId: 1,
    operatorRegistry: contract,
    paymentRpcUrl: url,
    paymentChainId: 1,
    paymentPool: contract,
  });
  await client.shutdown();
} finally {
  rmSync(dataDir, { recursive: true, force: true });
}
console.log(
  `@decdn/client loads on ${process.platform}-${process.arch}, and a client opens and shuts down`,
);
