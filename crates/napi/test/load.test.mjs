import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { cpSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { pathToFileURL } from "node:url";

import { ENTRY, PACKAGES, scratch } from "./package.mjs";

/** What a process prints as an error when `code` runs in it. */
function fails(code) {
  const ran = spawnSync(
    process.execPath,
    ["--input-type=module", "--eval", code],
    { encoding: "utf8" },
  );
  assert.notEqual(ran.status, 0, ran.stdout);
  return ran.stderr;
}

test("a platform without a build is named", () => {
  const error = fails(`
    Object.defineProperty(process, "platform", { value: "sunos" });
    await import(${JSON.stringify(ENTRY)});
  `);
  assert.match(error, /has no build for sunos-\w+, only for darwin-arm64, /);
});

/** The main package on its own, as --omit=optional leaves it. */
function alone(t) {
  const main = join(scratch(t), "node_modules/@decdn/client");
  cpSync(join(PACKAGES, "client"), main, { recursive: true });
  return pathToFileURL(join(main, "dist/index.js")).href;
}

test("the package it lacks is named", (t) => {
  const error = fails(`await import(${JSON.stringify(alone(t))})`);
  assert.match(error, /could not load @decdn\/client-[a-z0-9-]+\. /);
  assert.match(error, /Cannot find module/);
});

test(
  "Linux without glibc takes the musl build",
  { skip: process.platform !== "linux" },
  (t) => {
    const error = fails(`
      process.report.getReport = () => ({ header: {} });
      await import(${JSON.stringify(alone(t))});
    `);
    assert.match(error, /could not load @decdn\/client-linux-\w+-musl\. /);
  },
);

test("each system takes its own build", (t) => {
  for (const [platform, arch, name] of [
    ["win32", "arm64", "win32-arm64-msvc"],
    ["win32", "x64", "win32-x64-msvc"],
    ["darwin", "arm64", "darwin-arm64"],
  ]) {
    const error = fails(`
      Object.defineProperty(process, "platform", { value: "${platform}" });
      Object.defineProperty(process, "arch", { value: "${arch}" });
      await import(${JSON.stringify(alone(t))});
    `);
    assert(error.includes(`could not load @decdn/client-${name}. `), error);
  }
});

test(
  "loading looks up no host name",
  { skip: process.platform !== "linux" },
  () => {
    // A report names the peer of each open socket, unless told not to.
    const ran = spawnSync(
      process.execPath,
      [
        "--input-type=module",
        "--eval",
        `
          const { report } = process;
          const getReport = report.getReport.bind(report);
          const during = [];
          report.getReport = () => {
            during.push(report.excludeNetwork);
            return getReport();
          };
          await import(${JSON.stringify(ENTRY)});
          console.log(JSON.stringify([during, report.excludeNetwork]));
        `,
      ],
      { encoding: "utf8" },
    );
    assert.equal(ran.stdout, "[[true],false]\n", ran.stderr);
  },
);

test("an application of CommonJS can require it", () => {
  const ran = spawnSync(
    process.execPath,
    [
      "--input-type=commonjs",
      "--eval",
      `console.log(typeof require(${JSON.stringify(join(PACKAGES, "client/dist/index.js"))}).Client.open)`,
    ],
    { encoding: "utf8" },
  );
  assert.equal(ran.stdout.trim(), "function", ran.stderr);
});
