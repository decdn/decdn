// The packages `pnpm build` lays out, as an application imports them.

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { ROOT } from "../scripts/pack.mjs";

export const PACKAGES = join(ROOT, "../../target/npm/node_modules/@decdn");
export const ENTRY = pathToFileURL(join(PACKAGES, "client/dist/index.js")).href;

/** A key, and its address. */
export const KEY = new Uint8Array(32).fill(7);
export const ADDRESS = "0x4a62316623ad457F02cDC5D997deD67a383EC569";

/** A directory that goes as the test `t` ends. */
export function scratch(t) {
  const dir = mkdtempSync(join(tmpdir(), "decdn-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

/** Settings of a network that is not there. A client opens on them, and its
 * downloads fail. */
export function nowhere(dataDir) {
  const url = "http://127.0.0.1:9";
  const contract = `0x${"11".repeat(20)}`;
  return {
    dataDir,
    governanceRpcUrl: url,
    governanceChainId: 1,
    operatorRegistry: contract,
    paymentRpcUrl: url,
    paymentChainId: 1,
    paymentPool: contract,
  };
}
