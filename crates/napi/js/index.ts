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

import { inspect } from "node:util";

import { load } from "./load.js";
import type * as addon from "./native.js";

const native = load();

/** The network to download from, and where to keep the client's state. */
export interface ClientConfig {
  /**
   * The directory of the client's payment records. Let the client create it,
   * and keep nothing else there. Keep it for as long as a key pays: it records
   * what each key has spent. Never use a copy of it: the nodes refuse payments
   * that go back on recorded ones. It also needs room for what each open
   * {@link BlobReader} has read.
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
  /** The most to pay a node for a MiB, in micro-USDC. `0`, the default, sets no limit. */
  maxRatePerMb?: number;
  /**
   * What a download that pays with `"own"` funds deposits into its key's pool,
   * in micro-USDC: 10 USDC by default. It tops the pool up to this as it
   * spends, so this limits no download's cost.
   */
  deposit?: number;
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
   * raise the old cap by more than this.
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
 * - `OWN_FUNDS`: the key lacks USDC or ETH, or the nodes refuse its pool.
 * - `NO_PROGRESS`: no byte arrived for 10 minutes, as when no node has the content.
 * - `DEPOSIT_UNCONFIRMED`: a deposit was sent and is not known to have arrived.
 * - `FILES`: some files of a bundle failed: {@link DecdnError.files} names them.
 * - `OTHER`: anything else.
 */
export type ErrorCode =
  | "CANCELLED"
  | "INVALID_ARGUMENT"
  | "KEY_IN_USE"
  | "BUSY"
  | "NEW_CAPABILITY"
  | "PUBLISHER_POOL"
  | "OWN_FUNDS"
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

/** `error` of the addon as the application sees it. */
function translate(error: unknown): unknown {
  if (!(error instanceof Error) || error instanceof DecdnError) return error;
  const [, code, message] = CODED.exec(error.message) ?? [];
  if (code !== undefined) {
    return new DecdnError(code as ErrorCode, message ?? "");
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

/** `funds` for the addon. No other value may pass for `"own"`, which spends. */
function payer(funds: Funds): addon.Funds {
  if (funds === "own") return { type: "Own" };
  if (typeof funds?.capability === "string") {
    return { type: "Capability", token: funds.capability };
  }
  throw new DecdnError(
    "INVALID_ARGUMENT",
    'funds: neither { capability: "dcap1:…" } nor "own"',
  );
}

/** `heard` for the addon, which has nowhere to send an error. */
function listener(
  heard: PayOptions["onRunningLow"],
): ((event: RunningLow) => void) | undefined {
  if (heard === undefined) return undefined;
  return (event) => {
    // Async, so it catches what `heard` throws as well as what it rejects with.
    const told = (async () => heard(event))();
    told.catch((error: unknown) => {
      process.emitWarning(`onRunningLow failed: ${inspect(error)}`, {
        type: "DecdnWarning",
      });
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
  deposit: true,
};

/**
 * The Ethereum address of `key`, a secp256k1 private key of 32 bytes. A
 * publisher's backend issues a capability to this address, and `"own"` funds
 * are the USDC it holds.
 */
export function addressOf(key: Uint8Array): string {
  return call(() => native.addressOf(key));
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
    // A misspelt `maxRatePerMb` would be no limit.
    const unknown = Object.keys(config).find(
      (name) => !Object.hasOwn(SETTINGS, name),
    );
    if (unknown !== undefined) {
      throw new DecdnError("INVALID_ARGUMENT", `${unknown}: no such setting`);
    }
    return new Client(await settle(() => clients.open(config)));
  }

  /**
   * Start a download of the `decdn:` URI `uri`. It waits for every download and
   * reader started before it with the same key.
   *
   * A blob lands at the file `out`, and replaces one that is there. A bundle,
   * or one file of a bundle, lands in the directory `out` at its path in the
   * bundle. It fails before it replaces a file that did not come from a bundle.
   *
   * The process stays up until the download ends.
   */
  get(uri: string, out: string, options: PayOptions): Download {
    const { key, funds, onRunningLow } = options;
    return new Download(
      call(() =>
        this.#native.get(uri, out, key, payer(funds), listener(onRunningLow)),
      ),
    );
  }

  /**
   * Read the `decdn:` URI `uri` at any offset. It names a blob or one file of a
   * bundle. An open reader holds its key until it is finished.
   *
   * The reader pays for what is read and for up to `readAhead` bytes past it,
   * and stops there until the next read. Each read elsewhere starts another
   * read-ahead.
   */
  stream(uri: string, options: StreamOptions): BlobReader {
    const { key, funds, onRunningLow, readAhead } = options;
    return new BlobReader(
      call(() =>
        this.#native.stream(
          uri,
          key,
          payer(funds),
          listener(onRunningLow),
          readAhead,
        ),
      ),
    );
  }

  /**
   * Cancel every download and reader and stop, which can take up to a minute.
   * After it, another client can open the data directory.
   *
   * Await it before the process ends if a download pays with `"own"` funds. An
   * exit in the middle of a deposit loses track of it: the USDC stays in the
   * key's pool on the chain, and the next download deposits again.
   */
  async shutdown(): Promise<void> {
    await settle(() => this.#native.shutdown());
  }
}

/** One download of a {@link Client}. */
export class Download {
  readonly #native: addon.Download;
  readonly #ended: Promise<void>;

  /** @internal */
  constructor(download: addon.Download) {
    this.#native = download;
    // A download with nothing that waits for it is cancelled as it is
    // garbage-collected.
    this.#ended = settle(async () => {
      const files = await download.wait();
      if (files.length > 0) {
        throw new DecdnError(
          "FILES",
          `${files.length} of the files failed`,
          files,
        );
      }
    });
    // An application that does not wait for it has no use for its error.
    this.#ended.catch(() => undefined);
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

  /** Resolves once the download is whole, and rejects with a {@link DecdnError}. */
  wait(): Promise<void> {
    return this.#ended;
  }

  /**
   * Pay with `capability` for `key` from now on. A capability for the same key
   * must raise the cap or the expiry of the one before it, and lower neither.
   */
  swap(key: Uint8Array, capability: string): void {
    call(() => this.#native.swap(key, capability));
  }
}

/** Reads one blob of a {@link Client} at any offset. End with {@link finish}. */
export class BlobReader {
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
  read(offset: number, maxBytes: number): Promise<Uint8Array> {
    return settle(() => this.#native.read(offset, maxBytes));
  }

  /** Pay with `capability` for `key` from now on, as {@link Download.swap} does. */
  swap(key: Uint8Array, capability: string): void {
    call(() => this.#native.swap(key, capability));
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
