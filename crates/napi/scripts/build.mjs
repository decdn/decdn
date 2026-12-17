// Builds the addon for this machine in the dev profile, and lays the packages
// out as npm installs them, in target/npm/node_modules. `js/native.d.ts` comes
// out of the addon build, and is checked in.

import { execFileSync } from "node:child_process";
import { readdirSync, rmSync } from "node:fs";
import { join } from "node:path";

import { pack, ROOT } from "./pack.mjs";

const run = (program, args) =>
  execFileSync(join(ROOT, "node_modules/.bin", program), args, {
    cwd: ROOT,
    stdio: "inherit",
    shell: process.platform === "win32",
  });

const target = join(ROOT, "../../target");
const built = join(target, "npm/addon");
rmSync(built, { recursive: true, force: true });
run("napi", [
  "build",
  "--platform",
  "--no-js",
  "--manifest-path",
  "Cargo.toml",
  "--target-dir",
  target,
  "--output-dir",
  built,
  "--dts",
  "../../../crates/napi/js/native.d.ts",
  "--",
  "--locked",
]);
rmSync(join(ROOT, "dist"), { recursive: true, force: true });
run("tsc", []);

// decdn.<platform>.node
const [addon] = readdirSync(built).filter((name) => name.endsWith(".node"));
pack(join(target, "npm/node_modules"), {
  [addon.split(".")[1]]: join(built, addon),
});
