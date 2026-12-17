// Type-checks the code of the readme, as one module, and `test/types.mts`
// against the built package.

import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";

import { ROOT } from "./pack.mjs";

const readme = readFileSync(join(ROOT, "README.md"), "utf8");
const code = [...readme.matchAll(/^```ts\n([^]*?)^```$/gm)].map(([, ts]) => ts);
// An empty extract would pass.
if (code.length < 4) throw new Error(`the readme has ${code.length} examples`);

// Beside the node_modules that `pnpm build` lays out.
const dir = join(ROOT, "../../target/npm/types");
rmSync(dir, { recursive: true, force: true });
mkdirSync(dir, { recursive: true });
writeFileSync(join(dir, "readme.mts"), code.join("\n"));
copyFileSync(join(ROOT, "test/types.mts"), join(dir, "types.mts"));
execFileSync(
  join(ROOT, "node_modules/.bin/tsc"),
  [
    "--ignoreConfig",
    "--noEmit",
    "--strict",
    "--target",
    "ES2023",
    "--module",
    "NodeNext",
    "--typeRoots",
    join(ROOT, "node_modules/@types"),
    "--types",
    "node",
    join(dir, "readme.mts"),
    join(dir, "types.mts"),
  ],
  { stdio: "inherit", shell: process.platform === "win32" },
);
