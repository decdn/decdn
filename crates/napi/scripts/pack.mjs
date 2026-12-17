// Lays out the npm packages of @decdn/client from a build of its TypeScript and
// the addon of each platform.

import { execFileSync } from "node:child_process";
import {
  cpSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

export const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..");
const LICENSES = ["LICENSE-APACHE", "LICENSE-MIT"];

/** Run `program` of the development dependencies. */
export function run(program, args) {
  execFileSync(join(ROOT, "node_modules/.bin", program), args, {
    cwd: ROOT,
    stdio: "inherit",
    shell: process.platform === "win32",
  });
}

/** Build the TypeScript into `dist`, which `pack` reads. */
export function compile() {
  rmSync(join(ROOT, "dist"), { recursive: true, force: true });
  run("tsc", []);
}

/** The version of the cargo workspace, which is that of every package. */
export function version() {
  const manifest = readFileSync(join(ROOT, "../../Cargo.toml"), "utf8");
  const [, table] = manifest.split(/^\[workspace\.package\]$/m);
  const found = /^version = "([^"]+)"$/m.exec(table ?? "");
  if (!found) throw new Error("Cargo.toml names no workspace version");
  return found[1];
}

/** Write the package `name` of `manifest` under `out`, with `files` in it. */
function write(out, manifest, files) {
  const dir = join(out, manifest.name);
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  for (const [from, to] of files) {
    cpSync(from, join(dir, to), { recursive: true });
  }
  writeFileSync(
    join(dir, "package.json"),
    `${JSON.stringify(manifest, null, 2)}\n`,
  );
}

/**
 * Write the main package, and one package for each entry of `addons`, which
 * maps a platform such as `linux-x64-gnu` to its built addon.
 */
export function pack(out, addons) {
  const source = JSON.parse(readFileSync(join(ROOT, "package.json"), "utf8"));
  const shared = {
    version: version(),
    license: source.license,
    homepage: source.homepage,
    repository: source.repository,
    bugs: source.bugs,
    engines: source.engines,
    publishConfig: { access: "public" },
  };
  const licenses = LICENSES.map((name) => [join(ROOT, name), name]);
  const optionalDependencies = {};
  for (const [platform, addon] of Object.entries(addons)) {
    const [os, cpu, abi] = platform.split("-");
    const name = `${source.name}-${platform}`;
    optionalDependencies[name] = shared.version;
    write(
      out,
      {
        name,
        description: `The ${platform} build of ${source.name}.`,
        ...shared,
        main: "decdn.node",
        files: ["decdn.node", ...LICENSES],
        os: [os],
        cpu: [cpu],
        ...(os === "linux" && { libc: [abi === "gnu" ? "glibc" : "musl"] }),
      },
      [[addon, "decdn.node"], ...licenses],
    );
  }
  write(
    out,
    {
      name: source.name,
      description: source.description,
      keywords: source.keywords,
      ...shared,
      type: source.type,
      exports: source.exports,
      files: [...source.files, ...LICENSES],
      optionalDependencies,
    },
    [
      [join(ROOT, "dist"), "dist"],
      [join(ROOT, "README.md"), "README.md"],
      ...licenses,
    ],
  );
}
