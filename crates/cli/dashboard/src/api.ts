// The body of `GET /_status`, field for field as `decdn dashboard`
// serializes it: the `decdn get` runs on the host, the gateway's own
// `/_status` body, and the node's admin reads. src/fixtures/ holds both
// bodies as the Rust tests pin them, and contract.test.ts checks these types
// against them.

// The gateway's `/_status` body, which the dashboard passes through.

export interface Counters {
  bytes_served: number;
  requests_ok: number;
  requests_not_found: number;
  requests_refused: number;
  requests_payment_required: number;
  pull_failures_funding: number;
  pull_failures_other: number;
  pulls_active: number;
  pointer_updates: number;
  cache_hits: number;
}

/** The capability a pull pays with: its delegate key and its pool. */
export interface Payer {
  signer: string;
  pool: string;
}

export interface ActivePull {
  hash: string;
  namespace: number | null;
  /** `[offset, length]` of a ranged pull. */
  range: [number, number] | null;
  payer: Payer;
  since_secs: number;
  delivered_bytes: number;
}

export interface Capability {
  cap: number;
  expiry: number;
  /** The hosts a scoped capability pays for; absent when unscoped. */
  hosts?: string[];
  /** MiB of the largest object it pays for; absent when it sets none. */
  max_blob_mb?: number;
  /**
   * MiB above which it pays only for a client with a clearance; absent
   * when it takes the gateway's `--challenge-above-mb`.
   */
  challenge_above_mb?: number;
  pool: string;
  signer: string;
  spent: boolean;
}

export interface Pointer {
  namespace: number;
  root: string;
  seq: number;
  signer: string;
}

export interface Lane {
  voucher_signer: string;
  provider: string;
  last_amount_micro_usdc: number;
  last_bytes_delivered: number;
}

export interface Pool {
  pool_id: string;
  chain_id: number;
  payment_pool: string;
  owner: string;
  token: string;
  deposit_micro_usdc: number;
  spent_micro_usdc: number;
  lanes: Lane[];
}

export interface DelegateLanes {
  signer: string;
  pool_id: string;
  /** As the store holds them: each pull writes its lanes when it ends. */
  lanes: Lane[];
  /** What the key signed for, counting the pulls in flight. */
  spent_micro_usdc: number;
  /** The lane bytes the same vouchers paid for. */
  bytes_delivered: number;
}

export interface PoolSnapshot {
  pools: { pools: Pool[]; skipped: string[] };
  delegate_lanes: DelegateLanes[];
}

export interface GatewayStatus {
  mode: "loopback" | "public";
  version: string;
  started_unix: number;
  uptime_secs: number;
  listen: string;
  chain_id: number;
  payment_pool: string;
  counters: Counters;
  active_pulls: ActivePull[];
  capabilities: Capability[];
  pointers: Pointer[] | null;
  pools: PoolSnapshot | null;
  pool_error: string | null;
}

// The `decdn get` runs this host recorded.

export interface Paid {
  amount_micro_usdc: number;
  /** The wire bytes the amount pays for. */
  bytes: number;
}

export interface NodePaid extends Paid {
  /** The node's operator address. */
  provider: string;
}

/** An ended bundle or entry run's counts, as its summary prints them. */
export interface BundleCounts {
  fetched: number;
  linked: number;
  skipped: number;
  /** Distinct blobs made from a whole file already on disk. */
  reused: number;
  excluded: number;
  failed: number;
  not_run: number;
}

/**
 * What a run pulls. A bundle run carries its file progress and, once it
 * ended, its counts. An entry run carries its counts and no file progress.
 * A blob run carries neither.
 */
export type PullTarget =
  | { kind: "blob" }
  | {
      kind: "entry";
      /** Set once the run ended with a summary; null while it runs, when it ended before one, or when it streamed to stdout. */
      counts: BundleCounts | null;
    }
  | {
      kind: "bundle";
      /** Distinct blobs the run started. */
      files_started: number;
      /** Blobs the run landed. */
      files_landed: number;
      /** Set once the run ended with a summary; null while it runs or when it ended before one. */
      counts: BundleCounts | null;
    };

export type PullKind = PullTarget["kind"];

/** What every run's record carries, whatever its kind and state. */
export type PullFields = PullTarget & {
  uri: string;
  /** A file, a directory, or `-` for stdout. */
  output: string;
  pid: number;
  started_unix_ms: number;
  /** The run's heartbeat. */
  updated_unix_ms: number;
  /** The content position, the resumed bytes included. */
  received_bytes: number;
  /** What this run fetched and paid for. */
  downloaded_bytes: number;
  /** What earlier, interrupted runs fetched and this run resumed. */
  resumed_bytes: number;
  /** What came from whole files already on disk. */
  reused_bytes: number;
  /** Null until the run knows what it fetches. */
  expected_bytes: number | null;
  paid: Paid;
  nodes: NodePaid[];
  /** Says `running`, but its heartbeat stopped: it exited without a summary. */
  stale: boolean;
};

/** A run whose record says it is live. */
export type RunningPull = PullFields & { state: "running" };

/** A run that ended: when, and for a failure or a give-up, why. */
export type EndedPull = PullFields &
  (
    | { state: "done"; finished_unix_ms: number }
    | { state: "interrupted"; finished_unix_ms: number }
    | { state: "failed"; finished_unix_ms: number; error: string }
    | { state: "gave_up"; finished_unix_ms: number; error: string }
  );

export type PullRecord = RunningPull | EndedPull;

export type PullState = PullRecord["state"];

/** A file in the records directory that did not read as a record. */
export interface UnreadableRecord {
  /** The file's path. */
  path: string;
  /** Why: the read error, or what in it does not parse. */
  error: string;
}

export interface Pulls {
  /** The directory the records live in. */
  dir: string;
  /** Null before the first read. */
  updated_unix_ms: number | null;
  /** Newest first. */
  active: RunningPull[];
  /** Newest first. */
  recent: EndedPull[];
  /** The `*.json` files in `dir` that did not read as a record, sorted by path. */
  unreadable: UnreadableRecord[];
  /** Why `dir` cannot be listed; the lists are then empty. */
  error: string | null;
}

/** The gateway at `--gateway`, as the dashboard last asked it. */
export type GatewaySection = {
  url: string;
  updated_unix_ms: number | null;
} & (
  | { state: "waiting" }
  | { state: "absent" }
  | { state: "error"; message: string }
  | { state: "up"; status: GatewayStatus }
);

// The node's admin reads, mirroring decdn-common's `admin` DTOs.

export type BindingStatus = "bound" | "mismatch" | "unbound" | "unknown";

export interface HealthResponse {
  node_id: string;
  uptime_s: number;
  in_flight_streams: number;
  binding: BindingStatus;
  bound_node_id: string | null;
  registry_active: boolean;
}

export interface BucketStat {
  index: number;
  fill: number;
}

export interface RoutingHealth {
  total_peers: number;
  non_empty_buckets: number;
  buckets: BucketStat[];
  bucket_capacity: number;
  refresh_interval_s: number;
  last_refresh_us: number | null;
}

export interface RecordStoreHealth {
  records: number;
  capacity: number;
}

export interface RepublishHealth {
  scheduled_records: number;
}

export interface PullThroughStatus {
  enabled: boolean;
  buyer_wallet_micro_usdc: number | null;
}

export interface StatusResponse {
  node_id: string;
  routing: RoutingHealth;
  known_participants: number;
  record_store: RecordStoreHealth;
  republish: RepublishHealth;
  chain_deny_tags: number;
  operator_address: string | null;
  pull_through: PullThroughStatus | null;
}

export interface LaneSnapshot {
  /** The PaymentPool contract, as a CAIP-10 account. */
  pool: string;
  pool_id: string;
  /** The pool owner; null when the node could not name it. */
  counterparty: string | null;
  voucher_signer: string;
  /** The node's whole accrued claim on the lane, redeemed or not. */
  outstanding_micro_usdc: number;
  unredeemed_micro_usdc: number;
  deposit_micro_usdc: number;
  /** Null when no voucher arrived since the node started. */
  seconds_since_last_voucher: number | null;
  settlement_eligible: boolean;
}

export interface LanesResponse {
  lanes: LaneSnapshot[];
  redeem_threshold_micro_usdc: number;
}

export interface EarningsPeriod {
  from_unix: number;
  net_micro_usdc: number;
  gross_micro_usdc: number;
  bytes_settled: number;
  settlements: number;
}

export interface LastSettlement {
  at_unix: number;
  tx_hash: string;
  block_number: number;
  net_micro_usdc: number;
}

export interface PendingRedeem {
  /** An upper bound on the next sweep. */
  micro_usdc: number;
  lanes: number;
  /** Owed on lanes no sweep redeems. */
  stranded_micro_usdc: number;
  stranded_lanes: number;
  last_sweep_at_unix: number | null;
  next_sweep_at_unix: number | null;
}

export interface EarningsResponse {
  operator_address: string | null;
  /** The time the figures cover from: no settlement landed before it is counted. */
  covered_from_unix: number;
  last_24h: EarningsPeriod;
  last_7d: EarningsPeriod;
  since_ledger_start: EarningsPeriod;
  since: EarningsPeriod | null;
  last_settlement: LastSettlement | null;
  pending: PendingRedeem | null;
  pools: PoolEarnings[];
}

/**
 * Where an operator stands in the registry this epoch. `origin` is a
 * registered operator with no run that is backed or seated in a namespace:
 * participation is optional for an origin. `no_run` is a registered operator
 * with no run that is lapsed, or an origin whose seats could not be read.
 */
export type Participation =
  "unregistered" | "participating" | "joining" | "origin" | "lapsed" | "no_run";

/**
 * The operator's seat in the registry: its TOKEN deposit, the per-epoch
 * capacity burn it pays, and whether it participates. TOKEN amounts are
 * base-unit decimal strings (18 decimals).
 */
export interface SeatView {
  operator: string;
  registered: boolean;
  participation: Participation;
  participating: boolean;
  /** Registered with no run, and no origin; false for `no_run`. */
  lapsed: boolean;
  /** Known to be backed or seated in a namespace, participating or not. */
  origin: boolean;
  /** The namespaces the node config gives an origin backend for. */
  backed_namespaces: number[];
  /** The namespaces that seat the operator on-chain; null when unread. */
  seated_namespaces: number[] | null;
  /** Why `seated_namespaces` is null; null otherwise. */
  seats_unread_reason: string | null;
  /** The first epoch of the current run; null with no run. */
  participating_since: number | null;
  deposit_base: string;
  rate_base: string;
  burn_per_epoch_base: string;
  /** Whole epochs the deposit pays for; null when an epoch burns nothing. */
  epochs_left: number | null;
  /** The seat runs on fewer than four epochs of deposit. */
  low_deposit: boolean;
  effective_mbps: number;
  declared_mbps: number;
  /** The floor of the current run, or the one a join takes. */
  floor_mbps: number;
}

export interface ProtocolShare {
  pending_micro_usdc: number;
}

/** Earnings through one PaymentPool contract. */
export interface PoolEarnings {
  /** The contract, as a CAIP-10 account. */
  pool: string;
  settled: EarningsPeriod;
  /** Null when the read failed. */
  protocol_share: ProtocolShare | null;
}

export interface BuyerLaneSnapshot {
  voucher_signer: string;
  provider: string;
  last_amount_micro_usdc: number;
  last_bytes_delivered: number;
}

export interface BuyerPoolSnapshot {
  pool_id: string;
  chain_id: number;
  payment_pool: string;
  owner: string;
  token: string;
  deposit_micro_usdc: number;
  spent_micro_usdc: number;
  lanes: BuyerLaneSnapshot[];
}

export interface BuyerPoolsResponse {
  pools: BuyerPoolSnapshot[];
  skipped: string[];
}

/** Per-second rates since the scrape before. */
export interface NodeRates {
  hits: number;
  misses: number;
  bytes: number;
}

/** The node's `/metrics`, as `decdn node top` reads it. */
export interface NodeMetrics {
  uptime_seconds: number;
  active_connections: number;
  dispatch_in_flight: number;
  /** Paid serves answered from held bytes, complete and partial hits. */
  serve_cache_hits: number;
  /** Paid serves the node could not answer from held bytes. */
  serve_cache_misses: number;
  /** Bao wire bytes written to clients and downstream nodes. */
  bytes_served: number;
  /** Micro-USDC in accepted vouchers not yet redeemed. */
  unredeemed_usdc: number;
  rpc_healthy: boolean;
  /** Null on the first scrape. */
  rates: NodeRates | null;
  /** Serve hits over hits and misses since start; null before either. */
  hit_rate: number | null;
}

/**
 * One of the node's reads, as the dashboard last made it. `unconfigured`:
 * the node runs without what the read reports.
 */
export type Part<T> = { updated_unix_ms: number | null } & (
  | { state: "waiting" }
  | { state: "ok"; value: T }
  | { state: "unconfigured"; message: string }
  | { state: "error"; message: string }
);

/**
 * Whether a node answers at the admin URL: what its health read says.
 * `error`: the health read failed other than by a refused connection, and
 * the other reads may still have answered.
 */
export type NodeState =
  | { state: "waiting" }
  | { state: "absent" }
  | { state: "up" }
  | { state: "error"; message: string };

export type NodeSection = {
  admin_url: string;
  metrics_url: string;
  health: Part<HealthResponse>;
  status: Part<StatusResponse>;
  metrics: Part<NodeMetrics>;
  lanes: Part<LanesResponse>;
  earnings: Part<EarningsResponse>;
  pools: Part<BuyerPoolsResponse>;
  seat: Part<SeatView>;
} & NodeState;

/** The dashboard's `/_status` body. */
export interface Status {
  version: string;
  /** When the dashboard answered: the clock every `updated_unix_ms` is
   * measured against. */
  now_unix_ms: number;
  /** Whether the binary embeds the page's build. */
  dashboard_built: boolean;
  started_unix: number;
  pulls: Pulls;
  gateway: GatewaySection;
  node: NodeSection;
}

/** The header `/_status` reads the dashboard's token from. */
export const TOKEN_HEADER = "x-decdn-token";

export type Fetched =
  | { kind: "ok"; status: Status }
  | { kind: "unauthorized" }
  | { kind: "error"; message: string };

/** How long a read waits: the dashboard answers from memory, at once. */
export const STATUS_TIMEOUT_MS = 5_000;

/**
 * Read `/_status`, with `token` when there is one. A dashboard that does not
 * answer within `timeoutMs` is an error, so the page never shows a stalled
 * read as live.
 */
export async function fetchStatus(
  token: string | null,
  fetchImpl: typeof fetch = fetch,
  timeoutMs: number = STATUS_TIMEOUT_MS,
): Promise<Fetched> {
  const headers: Record<string, string> = {};
  if (token) headers[TOKEN_HEADER] = token;
  const signal = AbortSignal.timeout(timeoutMs);
  try {
    const response = await fetchImpl("/_status", {
      headers,
      cache: "no-store",
      signal,
    });
    if (response.status === 401) return { kind: "unauthorized" };
    if (!response.ok) {
      return {
        kind: "error",
        message: `${response.status} ${(await response.text()).trim()}`,
      };
    }
    const body: unknown = await response.json();
    if (
      typeof body !== "object" ||
      body === null ||
      !("pulls" in body) ||
      !("node" in body)
    ) {
      return {
        kind: "error",
        message: "the dashboard's answer is not its status",
      };
    }
    return { kind: "ok", status: body as Status };
  } catch (e) {
    if (signal.aborted) {
      return {
        kind: "error",
        message: `the dashboard did not answer within ${timeoutMs / 1000} s`,
      };
    }
    return {
      kind: "error",
      message: e instanceof Error ? e.message : String(e),
    };
  }
}
