// Each error has one code: in the addon, in the types and in the readme.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

import { ROOT } from "../scripts/pack.mjs";

const read = (path) => readFileSync(join(ROOT, path), "utf8");
const codes = (text, pattern) =>
  [...text.matchAll(pattern)].map(([, code]) => code).sort();

test("an application can tell each error by its code", () => {
  const [, variants] = /pub enum GetError \{\n([^]*?)\n\}/.exec(
    read("../ffi/src/lib.rs"),
  );
  const named = codes(variants, /^ {4}([A-Z]\w+)/gm)
    .map((name) => name.replace(/(?<=.)(?=[A-Z])/g, "_").toUpperCase())
    .sort();
  assert(named.includes("NEW_CAPABILITY"), named.join());

  const addon = read("src/lib.rs");
  for (const [, variant, code] of addon.matchAll(
    /GetError::(\w+)(?: \{ \.\. \})? => "(\w+)"/g,
  )) {
    assert.equal(code.replaceAll("_", ""), variant.toUpperCase());
  }
  assert.deepEqual(codes(addon, /GetError::\w+.* => "(\w+)"/g), named);

  const types = read("js/index.ts");
  assert.deepEqual(codes(types, /^ {2}\| "(\w+)"/gm), named);
  assert.deepEqual(codes(types, /^ \* - `([A-Z_]+)`:/gm), named);
  assert.deepEqual(codes(read("README.md"), /^\| `([A-Z_]+)` \|/gm), named);
});
