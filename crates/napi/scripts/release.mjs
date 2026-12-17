// Packs the npm packages of a release, one tarball each, from the addon of
// every platform:
//
//   node scripts/release.mjs <addons> <out>
//
// <addons> holds `<platform>.node` for each platform that `js/load.ts` lists.

import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

import { compile, pack, ROOT } from "./pack.mjs";

const [addons, out] = process.argv.slice(2).map((path) => resolve(path));
if (!out) throw new Error("usage: release.mjs <addons> <out>");

compile();
const { PLATFORMS } = await import(
  pathToFileURL(join(ROOT, "dist/load.js")).href
);
const laidOut = join(ROOT, "../../target/npm/release");
rmSync(laidOut, { recursive: true, force: true });
pack(
  laidOut,
  Object.fromEntries(
    PLATFORMS.map((name) => [name, join(addons, `${name}.node`)]),
  ),
);

mkdirSync(out, { recursive: true });
for (const name of ["client", ...PLATFORMS.map((p) => `client-${p}`)]) {
  execFileSync("npm", ["pack", "--ignore-scripts", "--pack-destination", out], {
    cwd: join(laidOut, "@decdn", name),
    stdio: "inherit",
  });
}
