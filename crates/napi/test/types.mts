// What TypeScript makes of the package. `check-types.mjs` compiles this.

import { Client } from "@decdn/client";
import type { BlobReader, ClientConfig, Download } from "@decdn/client";

declare const config: ClientConfig;
declare const key: Uint8Array;

const client = await Client.open(config);
const funds = { capability: "dcap1:" };
const download: Download = client.get("decdn:", "out", { key, funds });
await download.wait();

const reader: BlobReader = client.stream("decdn:", { key, funds });
// What the web's own types take.
new Response(await reader.read(0, 1));
new Blob([await reader.read(0, 1)]);

// @ts-expect-error: only a client starts one.
new (await import("@decdn/client")).Download();
// @ts-expect-error: only a client starts one.
new (await import("@decdn/client")).BlobReader();
// @ts-expect-error: funds have no default.
client.get("decdn:", "out", { key });
// @ts-expect-error: a limit is a setting of the client.
client.get("decdn:", "out", { key, funds, maxRatePerMb: 1 });
