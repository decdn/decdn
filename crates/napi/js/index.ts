/**
 * Download and stream `decdn:` URIs, and pay the nodes that serve them.
 *
 * {@link Client.open} opens a client, {@link Client.get} downloads to files,
 * and {@link Client.stream} reads at any offset. {@link Funds} says whose money
 * pays.
 *
 * Every count is a whole number: bytes, micro-USDC and Unix seconds.
 *
 * @module
 */

import { inspect, types } from "node:util";

import { load } from "./load.js";
import { notices } from "./notices.js";
import type * as addon from "./native.js";

const native = load();

/** The network to download from, and where to keep the client's state. */
export interface ClientConfig {
  /**
   * The directory of the client's payment records. Let the client create it,
   * and keep nothing else there. Keep it for as long as a key pays: it records
   * what each key has spent. Never use a copy of it: the nodes refuse payments
   * that go back on recorded ones. It also needs room for what each open
   * {@link BlobReader} has read and its read-ahead.
   */
  dataDir: string;
  /** The JSON-RPC endpoint of the chain the nodes are registered on. */
  governanceRpcUrl: string;
  /** Its chain id. */
  governanceChainId: number;
  /** The address of its `OperatorRegistry` contract. */
  operatorRegistry: string;
  /** The JSON-RPC endpoint of the chain the paying pool is on. */
  paymentRpcUrl: string;
  /** Its chain id. */
  paymentChainId: number;
  /** The address of its `PaymentPool` contract. */
  paymentPool: string;
  /** The iroh relays to dial nodes through. Empty uses iroh's own. */
  relayUrls?: string[];
  /**
   * The most to pay a node for a MiB, in micro-USDC, from 1 to 1000: 20 by
   * default, about 0.019 USDC for a GB and twice the default price of a node.
   * 1000 accepts any price. Content that every node sells for more fails with
   * the code `PRICE_LIMIT`. A file of a bundle that every node sells for more
   * is one of the `FILES`, with the price in its reason.
   */
  maxRatePerMb?: number;
  /**
   * The slowest node to stay with, in bytes of content per second, at least 1.
   * When only one node still delivers, its last 30 seconds were below this,
   * and another one can take over, the rest of the content moves to that one. A
   * standby node or an origin takes over only once the slow node was alone for
   * 30 seconds. Each node gives way at most once per attempt at a blob. In a
   * bundle this applies only while the whole download is below the value. Left
   * out, a slow node that is alone keeps the download.
   */
  minThroughputBps?: number;
  /**
   * What a download that pays with `"own"` funds deposits into its key's pool,
   * in micro-USDC: 10 USDC by default. It tops the pool up to this as it
   * spends, so this limits no download's cost. Keep it at least 1.25 times the
   * sum of a node's floor (1 USDC by default) and the price of one MiB: a node
   * refuses a pool that is down to its floor, and a shortfall under a fifth of
   * this deposit is not topped up.
   */
  deposit?: number;
  /**
   * The address of the `OriginAssignment` contract, on the chain the nodes are
   * registered on. With it, a download whose URI names a namespace asks that
   * namespace's origins once no node serves it. Left out, there is no such
   * fallback.
   */
  originAssignment?: string;
}

/**
 * Whose money pays for a download.
 *
 * - `{ capability }`: a publisher's. Its pool pays, up to the cap of the
 *   `dcap1:` token it issued for the key that pays.
 * - `"own"`: the key's own USDC. The download **spends it**: it deposits
 *   {@link ClientConfig.deposit} into a pool of the key's and tops it up as
 *   needed, and the key pays the gas. What a deposit does not spend stays in
 *   the pool, and later downloads use it.
 */
export type Funds = { capability: string } | "own";

/** A capability that is about to stop paying for its download. */
export interface RunningLow {
  /** What it can still pay, in micro-USDC. */
  headroom: number;
  /**
   * What the rest of the download costs, at the highest price of a node, in
   * micro-USDC. A capability's cap counts what the key has spent already, so
   * raise the old cap by more than this. For a reader it is the cost up to the
   * end of the file, also when the application reads less.
   */
  projectedNeed: number;
  /** When it expires, in Unix seconds. */
  expiresAt: number;
}

/** What pays for a download. */
export interface PayOptions {
  /** The secp256k1 private key that pays, 32 bytes. Use it with one client at a time. */
  key: Uint8Array;
  /** Whose money it pays with. There is no default. */
  funds: Funds;
  /**
   * Hears once of each capability that runs low, while the download goes on.
   * Get one with a higher cap and a later expiry from the publisher's backend,
   * and hand it to `swap`, here or later. Once nothing is left to pay with, the
   * download waits a minute for the swap, and then fails with `NEW_CAPABILITY`.
   * If this throws or rejects, the process emits a warning.
   */
  onRunningLow?: (event: RunningLow) => void | Promise<void>;
}

/** What pays for a reader, and how far it reads ahead. */
export interface StreamOptions extends PayOptions {
  /** How far past a read to fetch and pay: 16 MiB by default, 1 MiB at least. */
  readAhead?: number;
}

/** How far a download is. */
export interface Progress {
  /** The verified bytes. */
  received: number;
  /** The bytes of the whole download, once known. */
  total?: number;
}

/** One file of a bundle that could not be downloaded. */
export interface FileFailure {
  /** Its path in the bundle. */
  path: string;
  /** Why. */
  reason: string;
}

/**
 * Why a client, a download or a reader failed.
 *
 * - `CANCELLED`: it was cancelled, or its client shut down.
 * - `INVALID_ARGUMENT`: a setting or an argument is wrong.
 * - `KEY_IN_USE`: another download or reader pays with the key of a swap.
 * - `BUSY`: another client uses the data directory.
 * - `NEW_CAPABILITY`: the capability is spent, expired or refused. Get a new one.
 * - `PUBLISHER_POOL`: the publisher's pool cannot pay. The publisher tops it up.
 * - `OWN_FUNDS`: the key lacks USDC or ETH, or the nodes refuse its pool, as
 *   when `deposit` is too small for them. The message says which.
 * - `PRICE_LIMIT`: every node that has the content asks for more than
 *   `maxRatePerMb`. The message names the lowest price. A client with a higher
 *   limit resumes the download. A bundle fails with it only for its list of
 *   files: a file is one of the `FILES`.
 * - `NO_PROGRESS`: no byte arrived for 10 minutes, as when no node has the content.
 * - `DEPOSIT_UNCONFIRMED`: a deposit of the key's own USDC was sent and is not
 *   known to have arrived. The content can be in place. Start the download again
 *   **with the same client**: it waits up to a minute for that deposit. It
 *   deposits again only once that deposit has arrived or is lost, and otherwise
 *   fails the same way. A client opened anew does not know of the deposit.
 * - `FILES`: some files of a bundle failed: {@link DecdnError.files} names them.
 * - `OTHER`: anything else. A later version can give some of it a code of its
 *   own.
 */
export type ErrorCode =
  | "CANCELLED"
  | "INVALID_ARGUMENT"
  | "KEY_IN_USE"
  | "BUSY"
  | "NEW_CAPABILITY"
  | "PUBLISHER_POOL"
  | "OWN_FUNDS"
  | "PRICE_LIMIT"
  | "NO_PROGRESS"
  | "DEPOSIT_UNCONFIRMED"
  | "FILES"
  | "OTHER";

/** What a client, a download or a reader fails with. */
export class DecdnError extends Error {
  override readonly name = "DecdnError";
  /** Why. */
  readonly code: ErrorCode;
  /** The files that failed, with the code `FILES`. Every other file is in place. */
  readonly files: readonly FileFailure[];

  constructor(
    code: ErrorCode,
    message: string,
    files: readonly FileFailure[] = [],
  ) {
    super(message);
    this.code = code;
    this.files = files;
  }
}

/** An error of the addon: its message starts with the code. */
const CODED = /^([A-Z_]+) ([^]*)$/;

/** The codes Node-API gives an argument of the wrong type. */
const WRONG_TYPE = /^InvalidArg$|Expected$/;

/** `message`, with the price limit as {@link ClientConfig} spells it. */
function named(message: string): string {
  return message.replaceAll("max_rate_per_mb", "maxRatePerMb");
}

/** `error` of the addon as the application sees it. */
function translate(error: unknown): unknown {
  if (!(error instanceof Error) || error instanceof DecdnError) return error;
  const [, code, message] = CODED.exec(error.message) ?? [];
  if (code !== undefined) {
    // The client names a setting as it spells it, such as `relay_urls`.
    const setting = (message ?? "").replace(/^[a-z_]+(?=: )/, (name) =>
      name.replace(/_[a-z]/g, (part) => part.slice(1).toUpperCase()),
    );
    return new DecdnError(
      code as ErrorCode,
      code === "INVALID_ARGUMENT" ? setting : named(message ?? ""),
    );
  }
  const status = "code" in error ? String(error.code) : "";
  return new DecdnError(
    WRONG_TYPE.test(status) ? "INVALID_ARGUMENT" : "OTHER",
    error.message,
  );
}

function call<T>(body: () => T): T {
  try {
    return body();
  } catch (error) {
    throw translate(error);
  }
}

async function settle<T>(body: () => Promise<T>): Promise<T> {
  try {
    return await body();
  } catch (error) {
    throw translate(error);
  }
}

function invalid(name: string, why: string): DecdnError {
  return new DecdnError("INVALID_ARGUMENT", `${name}: ${why}`);
}

/** `value`, which must be a `type`: the addon's own error does not name it. */
function typed<T>(
  name: string,
  value: T,
  type: "string" | "number" | "function",
): T {
  if (typeof value !== type) throw invalid(name, `not a ${type}`);
  return value;
}

/** `key`, which must be bytes. The error leaves the value out: it is a secret. */
function bytes(key: Uint8Array): Uint8Array {
  if (!types.isUint8Array(key)) throw invalid("key", "not a Uint8Array");
  return key;
}

/** `given`, which must have no name that is not in `names`. Ignored, one that is
 * misspelt or in the wrong place would be a price limit that does not hold. */
function known<T extends object>(
  what: "config" | "options",
  given: T,
  names: Record<keyof T, true>,
): T {
  if (typeof given !== "object" || given === null) {
    throw invalid(what, "not an object");
  }
  // Also what it inherits, which is read as well.
  for (const name in given) {
    if (!Object.hasOwn(names, name)) {
      throw invalid(
        name,
        `no such ${what === "config" ? "setting" : "option"}`,
      );
    }
  }
  return given;
}

/** `funds` for the addon. No other value may pass for `"own"`, which spends. */
function payer(funds: Funds): addon.Funds {
  if (funds === "own") return { type: "Own" };
  if (typeof funds?.capability === "string") {
    return { type: "Capability", token: funds.capability };
  }
  throw invalid("funds", 'neither { capability: "dcap1:…" } nor "own"');
}

/** Warns the process of what went wrong with nobody to tell. */
function warn(what: string, error?: DecdnError): void {
  process.emitWarning(what, {
    type: "DecdnWarning",
    ...(error && {
      code: error.code,
      detail: error.files
        .map(({ path, reason }) => `${path}: ${reason}`)
        .join("\n"),
    }),
  });
}

/** `heard` for the addon, which has nowhere to send an error. */
function listener(
  heard: PayOptions["onRunningLow"],
): ((event: RunningLow) => void) | undefined {
  if (heard === undefined) return undefined;
  typed("onRunningLow", heard, "function");
  return (event) => {
    // Async, so it catches what `heard` throws as well as what it rejects with.
    const told = (async () => heard(event))();
    told.catch((error: unknown) => {
      warn(`onRunningLow failed: ${inspect(error)}`);
    });
  };
}

const SETTINGS: Record<keyof ClientConfig, true> = {
  dataDir: true,
  governanceRpcUrl: true,
  governanceChainId: true,
  operatorRegistry: true,
  paymentRpcUrl: true,
  paymentChainId: true,
  paymentPool: true,
  relayUrls: true,
  maxRatePerMb: true,
  minThroughputBps: true,
  deposit: true,
  originAssignment: true,
};

const PAY_OPTIONS: Record<keyof PayOptions, true> = {
  key: true,
  funds: true,
  onRunningLow: true,
};

const STREAM_OPTIONS: Record<keyof StreamOptions, true> = {
  ...PAY_OPTIONS,
  readAhead: true,
};

/**
 * The Ethereum address of `key`, a secp256k1 private key of 32 bytes. A
 * publisher's backend issues a capability to this address, and `"own"` funds
 * are the USDC it holds.
 */
export function addressOf(key: Uint8Array): string {
  return call(() => native.addressOf(bytes(key)));
}

// A thread of a client that outlives the end of the process can crash it.
const clients = new native.Clients();
process.on("exit", () => clients.halt());

/**
 * Downloads `decdn:` URIs. The downloads of one key run one at a time, in the
 * order they were started, and those of different keys run at once. A
 * {@link BlobReader} counts as a download for as long as it is open.
 */
export class Client {
  readonly #native: addon.Client;

  private constructor(client: addon.Client) {
    this.#native = client;
  }

  /** Open a client. Nothing is downloaded or paid until the first `get` or `stream`. */
  static async open(config: ClientConfig): Promise<Client> {
    known("config", config, SETTINGS);
    return new Client(await settle(() => clients.open(config)));
  }

  /**
   * Start a download of the `decdn:` URI `uri`, and return at once:
   * {@link Download.wait} resolves as it ends, and is what rejects if it fails.
   * The download waits for every download and reader started before it with the
   * same key.
   *
   * A blob lands at the file `out`, and replaces a file or a link that is there.
   * A bundle, or one file of a bundle, lands in the directory `out` at its path in the
   * bundle. It fails before it replaces a file that did not come from a bundle,
   * or that changed since.
   *
   * The process stays up until the download ends.
   *
   * As it ends, the process emits a `DecdnWarning` with the code
   * `POOL_REPLACED` for each pool of the key that no longer takes deposits and
   * that another replaced. A fault that does not end the download by itself is
   * a `DecdnWarning` with no code.
   */
  get(uri: string, out: string, options: PayOptions): Download {
    const { key, funds, onRunningLow } = known("options", options, PAY_OPTIONS);
    return new Download(
      uri,
      call(() =>
        this.#native.get(
          typed("uri", uri, "string"),
          typed("out", out, "string"),
          bytes(key),
          payer(funds),
          notices(`the download of ${uri}`),
          listener(onRunningLow),
        ),
      ),
    );
  }

  /**
   * Read the `decdn:` URI `uri` at any offset. It names a blob or one file of a
   * bundle. An open reader holds its key until it is finished.
   *
   * The reader pays for what is read and for up to `readAhead` bytes past it,
   * and stops there until the next read. Each read elsewhere starts another
   * read-ahead. One in the middle of a fetch also loses what is paid for and not
   * stored yet: up to `readAhead` bytes, paid for again if read later.
   *
   * The reader emits the process warnings that {@link Client.get} does, as it
   * is finished.
   */
  stream(uri: string, options: StreamOptions): BlobReader {
    const { key, funds, onRunningLow, readAhead } = known(
      "options",
      options,
      STREAM_OPTIONS,
    );
    return new BlobReader(
      call(() =>
        this.#native.stream(
          typed("uri", uri, "string"),
          bytes(key),
          payer(funds),
          notices(`the reader of ${uri}`),
          listener(onRunningLow),
          readAhead === undefined
            ? undefined
            : typed("readAhead", readAhead, "number"),
        ),
      ),
    );
  }

  /**
   * Cancel every download and reader and stop, which can take up to a minute.
   * After it, another client can open the data directory.
   *
   * Await it before the process ends if a download pays with `"own"` funds. An
   * exit in the middle of a deposit loses track of it. The USDC still reaches a
   * pool of the key's, and a later download uses it, but one that starts before
   * it arrives deposits again. Each download and reader also emits its
   * `POOL_REPLACED` warnings as it ends, which a process that exits first loses.
   */
  async shutdown(): Promise<void> {
    await settle(() => this.#native.shutdown());
  }
}

/** One download of a {@link Client}. */
class Download {
  readonly #native: addon.Download;
  readonly #ended: Promise<void>;
  #awaited = false;

  /** @internal */
  constructor(uri: string, download: addon.Download) {
    this.#native = download;
    // A download with nothing that waits for it is cancelled as it is
    // garbage-collected.
    this.#ended = settle(async () => {
      const files = await download.wait();
      if (files.length > 0) {
        throw new DecdnError(
          "FILES",
          `${files.length} of the files failed`,
          files.map((file) => ({ ...file, reason: named(file.reason) })),
        );
      }
    });
    // A failure with nobody waiting is no reason to end the process, as an
    // unhandled rejection would, but is not to go unseen either.
    this.#ended.catch((error: unknown) => {
      if (this.#awaited || !(error instanceof DecdnError)) return;
      if (error.code === "CANCELLED") return;
      warn(`the download of ${uri} failed: ${error.message}`, error);
    });
  }

  /** How far the download is. */
  progress(): Progress {
    return call(() => this.#native.progress());
  }

  /**
   * Stop the download. {@link wait} rejects once it has stopped, which can take
   * up to a minute. What reached the disk is kept, and the same `get` resumes
   * from it.
   */
  cancel(): void {
    call(() => this.#native.cancel());
  }

  /**
   * Resolves once the download is whole, and rejects with a {@link DecdnError}.
   * If a download fails before this is called, the process also emits a warning.
   */
  wait(): Promise<void> {
    this.#awaited = true;
    // A promise of its own: `#ended` has a handler, so dropping that one would
    // hide the error.
    return this.#ended.then();
  }

  /**
   * Pay with `capability` for `key` from now on. A capability for the same key
   * must raise the cap or the expiry of the one before it, and lower neither.
   * Throws with `INVALID_ARGUMENT` if `"own"` funds pay, and with `OTHER` once
   * the download has ended.
   */
  swap(key: Uint8Array, capability: string): void {
    call(() =>
      this.#native.swap(bytes(key), typed("capability", capability, "string")),
    );
  }
}

/** Reads one blob of a {@link Client} at any offset. End with {@link finish}. */
class BlobReader {
  readonly #native: addon.BlobReader;

  /** @internal */
  constructor(reader: addon.BlobReader) {
    this.#native = reader;
  }

  /** The blob's size, in bytes. It waits and fails as {@link read} does. */
  size(): Promise<number> {
    return settle(() => this.#native.size());
  }

  /**
   * Up to `maxBytes` verified bytes from `offset`: at least one, and none only
   * at or past the end or for a `maxBytes` of 0. It gives the first that are
   * there, at most 1 MiB, so read on from where they end.
   *
   * A read that fails does not end the reader, and the next one tries again:
   * after `NEW_CAPABILITY`, {@link swap} first.
   */
  read(offset: number, maxBytes: number): Promise<Uint8Array<ArrayBuffer>> {
    return settle(
      async () =>
        (await this.#native.read(
          typed("offset", offset, "number"),
          typed("maxBytes", maxBytes, "number"),
        )) as Uint8Array<ArrayBuffer>,
    );
  }

  /** Pay with `capability` for `key` from now on, as {@link Download.swap} does. */
  swap(key: Uint8Array, capability: string): void {
    call(() =>
      this.#native.swap(bytes(key), typed("capability", capability, "string")),
    );
  }

  /** End the reader, and the reads that wait on it. {@link finish} waits for that. */
  cancel(): void {
    call(() => this.#native.cancel());
  }

  /**
   * End the reader, and wait until it has let go of its key and its disk space.
   * Rejects with what ended the reader before.
   */
  finish(): Promise<void> {
    return settle(() => this.#native.finish());
  }
}

// As types only: a `new` one would have nothing behind it.
export type { BlobReader, Download };
