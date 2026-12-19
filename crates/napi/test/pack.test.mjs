// The npm packages, as `pack.mjs` lays them out for every platform.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { pathToFileURL } from "node:url";

import { pack, ROOT } from "../scripts/pack.mjs";
import { PACKAGES, scratch } from "./package.mjs";

const { PLATFORMS } = await import(
  pathToFileURL(join(PACKAGES, "client/dist/load.js"))
);
const LICENSES = ["LICENSE-APACHE", "LICENSE-MIT"];

/** Lays out every package, and gives the manifest and the directory of each. */
function packed(t) {
  const dir = scratch(t);
  const addon = join(dir, "addon");
  writeFileSync(addon, "");
  pack(dir, Object.fromEntries(PLATFORMS.map((name) => [name, addon])));
  return (name) => {
    const at = join(dir, name);
    return [JSON.parse(readFileSync(join(at, "package.json"), "utf8")), at];
  };
}

/** The files npm uploads of the package in `dir`. */
function uploaded(dir) {
  const listed = execFileSync("npm", ["pack", "--dry-run", "--json"], {
    cwd: dir,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "ignore"],
    shell: process.platform === "win32",
  });
  const [{ files }] = Object.values(JSON.parse(listed));
  return files.map(({ path }) => path).sort();
}

test("the main package depends on the build of each platform", (t) => {
  const at = packed(t);
  const [main] = at("@decdn/client");
  const cargo = readFileSync(join(ROOT, "../../Cargo.toml"), "utf8");
  assert(cargo.includes(`\nversion = "${main.version}"\n`), main.version);
  assert.deepEqual(
    main.optionalDependencies,
    Object.fromEntries(
      PLATFORMS.map((name) => [`@decdn/client-${name}`, main.version]),
    ),
  );
  assert.equal(main.engines.node, ">=22.12");
});

test("npm installs a build on its own platform only", (t) => {
  const at = packed(t);
  const [main] = at("@decdn/client");
  const systems = PLATFORMS.map((name) => {
    const [manifest] = at(`@decdn/client-${name}`);
    const { os, cpu, libc, version, main: entry } = manifest;
    assert.equal(version, main.version);
    assert.equal(entry, "decdn.node");
    return [name, os, cpu, libc];
  });
  assert.deepEqual(systems, [
    ["darwin-arm64", ["darwin"], ["arm64"], undefined],
    ["darwin-x64", ["darwin"], ["x64"], undefined],
    ["linux-arm64-gnu", ["linux"], ["arm64"], ["glibc"]],
    ["linux-arm64-musl", ["linux"], ["arm64"], ["musl"]],
    ["linux-x64-gnu", ["linux"], ["x64"], ["glibc"]],
    ["linux-x64-musl", ["linux"], ["x64"], ["musl"]],
    ["win32-arm64-msvc", ["win32"], ["arm64"], undefined],
    ["win32-x64-msvc", ["win32"], ["x64"], undefined],
  ]);
});

test("npm uploads each file a package needs, and its licenses", (t) => {
  const at = packed(t);
  assert.deepEqual(uploaded(at("@decdn/client")[1]), [
    ...LICENSES,
    "README.md",
    "dist/index.d.ts",
    "dist/index.js",
    "dist/load.d.ts",
    "dist/load.js",
    "dist/notices.d.ts",
    "dist/notices.js",
    "package.json",
  ]);
  assert.deepEqual(uploaded(at("@decdn/client-linux-x64-gnu")[1]), [
    ...LICENSES,
    "decdn.node",
    "package.json",
  ]);
});
