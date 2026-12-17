import { createRequire } from "node:module";

export type Native = typeof import("./native.js");

/** Each platform with an addon, as its npm package ends. */
export const PLATFORMS = [
  "darwin-arm64",
  "darwin-x64",
  "linux-arm64-gnu",
  "linux-arm64-musl",
  "linux-x64-gnu",
  "linux-x64-musl",
  "win32-arm64-msvc",
  "win32-x64-msvc",
];

/** The platform this process runs on. */
function platform(): string {
  const name = `${process.platform}-${process.arch}`;
  if (process.platform === "win32") return `${name}-msvc`;
  if (process.platform !== "linux") return name;
  return `${name}-${glibc() ? "gnu" : "musl"}`;
}

/** The version of the glibc that Node.js runs on. musl has none. */
function glibc(): string | undefined {
  const report = process.report as typeof process.report & {
    excludeNetwork: boolean;
  };
  // With the network in it, a report waits for a DNS lookup of the peer of each
  // open socket.
  const before = report.excludeNetwork;
  report.excludeNetwork = true;
  try {
    const { header } = report.getReport() as {
      header: { glibcVersionRuntime?: string };
    };
    return header.glibcVersionRuntime;
  } finally {
    report.excludeNetwork = before;
  }
}

/** The addon of this platform, out of the optional dependency that holds it. */
export function load(): Native {
  const here = platform();
  if (!PLATFORMS.includes(here)) {
    throw new Error(
      `@decdn/client has no build for ${here}, only for ${PLATFORMS.join(", ")}`,
    );
  }
  const addon = `@decdn/client-${here}`;
  try {
    return createRequire(import.meta.url)(addon) as Native;
  } catch (cause) {
    throw new Error(
      `@decdn/client could not load ${addon}. It is an optional dependency: install ` +
        "without --omit=optional, and on the platform that runs it",
      { cause },
    );
  }
}
