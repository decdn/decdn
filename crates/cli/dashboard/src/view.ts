// Pure reads of a `Status` into what the panels show.
import type {
  BundleCounts,
  EarningsPeriod,
  EarningsResponse,
  EndedPull,
  GatewaySection,
  GatewayStatus,
  Lane,
  NodeSection,
  Part,
  Pool,
  PullKind,
  Pulls,
  SeatView,
  UnreadableRecord,
} from "./api";

export type Severity = "ok" | "warning" | "critical";

/** How close a share used is to its limit: 80% warns, 95% is critical. */
export function severity(used: number | null): Severity {
  if (used === null || used < 0.8) return "ok";
  return used < 0.95 ? "warning" : "critical";
}

function share(part: number, whole: number): number {
  return whole <= 0 ? 1 : Math.min(1, part / whole);
}

const same = (a: string, b: string) => a.toLowerCase() === b.toLowerCase();

export interface PoolRow {
  id: string;
  owner: string;
  deposit: number;
  spent: number;
  /** An upper bound on what every signer on the pool may still spend: the
   * spend is a lower bound, missing vouchers that no node redeemed yet. */
  headroom: number;
  used: number;
  severity: Severity;
  lanes: Lane[];
}

/** The gateway store's pools, with an upper bound on each one's headroom. */
export function pools(status: GatewayStatus): PoolRow[] {
  return poolRows(status.pools?.pools.pools ?? []);
}

/** `list`, with an upper bound on the headroom each pool has left. */
export function poolRows(list: Pool[]): PoolRow[] {
  return list.map((p) => {
    const used = share(p.spent_micro_usdc, p.deposit_micro_usdc);
    return {
      id: p.pool_id,
      owner: p.owner,
      deposit: p.deposit_micro_usdc,
      spent: p.spent_micro_usdc,
      headroom: Math.max(0, p.deposit_micro_usdc - p.spent_micro_usdc),
      used,
      severity: severity(used),
      lanes: p.lanes,
    };
  });
}

export interface CapabilityRow {
  signer: string;
  pool: string;
  /** The hosts it pays for; null when it pays for any request. */
  hosts: string[] | null;
  cap: number;
  expiry: number;
  exhausted: boolean;
  /**
   * What its key signed for, the pulls in flight included; null when
   * unknown.
   */
  spentMicro: number | null;
  bytes: number | null;
  used: number | null;
  /** The pulls in flight its key pays for, whose spend may still grow. */
  inFlight: number;
  severity: Severity;
}

/** Each capability, with what its delegate key's lanes spent of its cap. */
export function capabilities(status: GatewayStatus): CapabilityRow[] {
  const delegates = status.pools?.delegate_lanes;
  return status.capabilities.map((c) => {
    const mine = delegates?.filter(
      (d) => same(d.signer, c.signer) && same(d.pool_id, c.pool),
    );
    const spentMicro =
      mine?.reduce((sum, d) => sum + d.spent_micro_usdc, 0) ?? null;
    const bytes = mine?.reduce((sum, d) => sum + d.bytes_delivered, 0) ?? null;
    const used = spentMicro === null ? null : share(spentMicro, c.cap);
    const inFlight = status.active_pulls.filter(
      (p) => same(p.payer.signer, c.signer) && same(p.payer.pool, c.pool),
    ).length;
    return {
      signer: c.signer,
      pool: c.pool,
      hosts: c.hosts ?? null,
      cap: c.cap,
      expiry: c.expiry,
      exhausted: c.spent,
      spentMicro,
      bytes,
      used,
      inFlight,
      severity: c.spent ? "critical" : severity(used),
    };
  });
}

export interface LivePullRow {
  key: string;
  uri: string;
  kind: PullKind;
  output: string;
  received: number;
  /** Of `received`, what earlier runs fetched and this one resumed. */
  resumed: number;
  expected: number | null;
  /** The share received; null until the run knows its size. */
  done: number | null;
  /** A bundle run's blobs landed of those started; null for a blob or entry run. */
  files: string | null;
  paidMicro: number;
  nodes: number;
  /** Since the run started, as of the last read of the records. */
  ageSecs: number;
  /** The run exited without its last write. */
  stale: boolean;
}

const pullKey = (p: { pid: number; started_unix_ms: number; uri: string }) =>
  `${p.pid}-${p.started_unix_ms}-${p.uri}`;

/** The `decdn get` runs whose record says `running`, newest first. */
export function livePulls(pulls: Pulls): LivePullRow[] {
  const now = pulls.updated_unix_ms;
  return pulls.active.map((p) => ({
    key: pullKey(p),
    uri: p.uri,
    kind: p.kind,
    output: p.output,
    received: p.received_bytes,
    resumed: p.resumed_bytes,
    expected: p.expected_bytes,
    done:
      p.expected_bytes === null
        ? null
        : share(p.received_bytes, p.expected_bytes),
    files:
      p.kind === "bundle"
        ? `${p.files_landed} of ${p.files_started} files`
        : null,
    paidMicro: p.paid.amount_micro_usdc,
    nodes: p.nodes.length,
    ageSecs: now === null ? 0 : (now - p.started_unix_ms) / 1000,
    stale: p.stale,
  }));
}

export type Tone = "ok" | "muted" | "critical";

const OUTCOME: Record<EndedPull["state"], { outcome: string; tone: Tone }> = {
  done: { outcome: "✓ Done", tone: "ok" },
  failed: { outcome: "⛔ Failed", tone: "critical" },
  interrupted: { outcome: "Interrupted", tone: "muted" },
  gave_up: { outcome: "⚠ Gave up", tone: "critical" },
};

/** One of a bundle or entry run's counts, as its summary line names it. */
export interface CountPart {
  text: string;
  /** Entries that failed, or that the run ended before. */
  critical: boolean;
}

/**
 * A bundle or entry run's non-zero counts, in its summary line's order; one
 * "nothing to fetch" part when every count is zero.
 */
export function countParts(c: BundleCounts): CountPart[] {
  const parts: [number, string, boolean][] = [
    [c.fetched, "fetched", false],
    [c.linked, "linked", false],
    [c.skipped, "skipped", false],
    [c.reused, "reused", false],
    [c.excluded, "excluded", false],
    [c.failed, "failed", true],
    [c.not_run, "not run", true],
  ];
  const named = parts
    .filter(([n]) => n > 0)
    .map(([n, label, critical]) => ({ text: `${n} ${label}`, critical }));
  return named.length > 0
    ? named
    : [{ text: "nothing to fetch", critical: false }];
}

export interface RecentPullRow {
  key: string;
  outcome: string;
  tone: Tone;
  uri: string;
  output: string;
  /** What this run downloaded: neither resumed nor reused. */
  downloaded: number;
  /** What earlier runs fetched and this one resumed. */
  resumed: number;
  /** What came from whole files already on disk. */
  reused: number;
  /** A bundle or entry run's counts; null for a blob run, or a run that
   * ended before its summary or streamed to stdout. */
  counts: CountPart[] | null;
  durationSecs: number;
  paidMicro: number;
  nodes: number;
  error: string | null;
}

/** The `decdn get` runs that ended, newest first. */
export function recentPulls(pulls: Pulls): RecentPullRow[] {
  return pulls.recent.map((p) => {
    const counts = p.kind === "bundle" || p.kind === "entry" ? p.counts : null;
    return {
      key: pullKey(p),
      ...OUTCOME[p.state],
      uri: p.uri,
      output: p.output,
      downloaded: p.downloaded_bytes,
      resumed: p.resumed_bytes,
      reused: p.reused_bytes,
      counts: counts === null ? null : countParts(counts),
      durationSecs: (p.finished_unix_ms - p.started_unix_ms) / 1000,
      paidMicro: p.paid.amount_micro_usdc,
      nodes: p.nodes.length,
      error: "error" in p ? p.error : null,
    };
  });
}

/** How many unreadable files the banner lists before it says how many more. */
const UNREADABLE_SHOWN = 5;

export interface UnreadableView {
  count: number;
  shown: UnreadableRecord[];
  more: number;
}

/** The files that did not read as a record, the first few by name. */
export function unreadableView(pulls: Pulls): UnreadableView {
  const all = pulls.unreadable;
  return {
    count: all.length,
    shown: all.slice(0, UNREADABLE_SHOWN),
    more: Math.max(0, all.length - UNREADABLE_SHOWN),
  };
}

/** What the gateway section says in place of its panels; null when up. */
export function gatewayLine(g: GatewaySection): string | null {
  switch (g.state) {
    case "waiting":
      return `Asking the gateway at ${g.url}…`;
    case "absent":
      return `No gateway at ${g.url}.`;
    case "error":
      return `Could not read the gateway at ${g.url}: ${g.message}`;
    case "up":
      return null;
  }
}

const isObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === "object" && v !== null && !Array.isArray(v);

/**
 * What is wrong with the shape of a gateway's `/_status` body, which the
 * dashboard passes through unchecked; null when the panels can read it.
 * Checks the top level only: a deeper fault is the error boundary's.
 */
export function gatewayShapeProblem(body: unknown): string | null {
  if (!isObject(body)) return "the body is not an object";
  if (body.mode !== "loopback" && body.mode !== "public") {
    return "it names no mode";
  }
  if (!isObject(body.counters)) return "it has no counters";
  for (const key of ["active_pulls", "capabilities"]) {
    if (!Array.isArray(body[key])) return `${key} is not a list`;
  }
  if (body.pointers !== null && !Array.isArray(body.pointers)) {
    return "pointers is not a list";
  }
  const p = body.pools;
  if (
    p !== null &&
    !(
      isObject(p) &&
      isObject(p.pools) &&
      Array.isArray(p.pools.pools) &&
      Array.isArray(p.pools.skipped) &&
      Array.isArray(p.delegate_lanes)
    )
  ) {
    return "pools is not a pool snapshot";
  }
  return null;
}

export interface NodeView {
  /** What the section says above its panels, or in their place. */
  line: string | null;
  alert: boolean;
  /** Whether the panels show: each from its own read. */
  panels: boolean;
}

/**
 * How the node section shows. A failed health read hides nothing: the
 * other reads may have answered, so each panel shows its own.
 */
export function nodeView(n: NodeSection): NodeView {
  switch (n.state) {
    case "waiting":
      return {
        line: `Asking the node at ${n.admin_url}…`,
        alert: false,
        panels: false,
      };
    case "absent":
      return {
        line: `No node at ${n.admin_url}.`,
        alert: false,
        panels: false,
      };
    case "error":
      return {
        line: `The node's health read failed: ${n.message}`,
        alert: true,
        panels: true,
      };
    case "up":
      return { line: null, alert: false, panels: true };
  }
}

/** How often the dashboard reads each source, in milliseconds. */
export const POLL_MS = {
  pulls: 1_000,
  gateway: 2_000,
  /** The node's health, status and metrics. */
  nodeFast: 2_000,
  /** The node's lanes, earnings and pools. */
  nodeSlow: 15_000,
} as const;

/** A read missed this many polls before the page calls it stale. */
const STALE_POLLS = 3;

/**
 * Seconds since a source was last read, once that is past three of its
 * polls; null while it is current, or before its first read.
 */
export function staleSecs(
  updatedUnixMs: number | null,
  nowUnixMs: number,
  pollMs: number,
): number | null {
  if (updatedUnixMs === null) return null;
  const age = nowUnixMs - updatedUnixMs;
  return age > STALE_POLLS * pollMs ? age / 1000 : null;
}

/** The stalest of `parts`, read every `pollMs`; null when all are current. */
export function stalestSecs(
  parts: { updated_unix_ms: number | null }[],
  nowUnixMs: number,
  pollMs: number,
): number | null {
  const ages = parts
    .map((p) => staleSecs(p.updated_unix_ms, nowUnixMs, pollMs))
    .filter((a) => a !== null);
  return ages.length === 0 ? null : Math.max(...ages);
}

export interface PartNote {
  text: string;
  /** A failed read, not an absent feature. */
  alert: boolean;
}

/** A read's value, or null while it has none. */
export function partValue<T>(part: Part<T>): T | null {
  return part.state === "ok" ? part.value : null;
}

/** What a node panel says in place of a read it has no value for. */
export function partNote(part: Part<unknown>): PartNote | null {
  switch (part.state) {
    case "ok":
      return null;
    case "waiting":
      return { text: "Waiting for the first read.", alert: false };
    case "unconfigured":
      return { text: part.message, alert: false };
    case "error":
      return { text: part.message, alert: true };
  }
}

export interface EarningsRow {
  label: string;
  period: EarningsPeriod;
}

/** The settled periods, the one a request asked for last. */
export function earningsRows(e: EarningsResponse): EarningsRow[] {
  const rows = [
    { label: "Last 24 h", period: e.last_24h },
    { label: "Last 7 days", period: e.last_7d },
    { label: "Since the ledger started", period: e.since_ledger_start },
  ];
  if (e.since) {
    rows.push({
      label: `Since ${new Date(e.since.from_unix * 1000).toISOString().slice(0, 10)}`,
      period: e.since,
    });
  }
  return rows;
}

export interface SeatLine {
  /** Where the operator stands. */
  text: string;
  /** The seat earns nothing now, or soon will not. */
  alert: boolean;
  /** The command that fixes it; null when nothing needs fixing. */
  fix: string | null;
}

/**
 * The namespaces an origin serves: the seated ones, else the backed ones.
 * `doctor` reports any namespace the two lists disagree on.
 */
function originNamespaces(s: SeatView): string {
  const seated = s.seated_namespaces ?? [];
  const ns = seated.length > 0 ? seated : s.backed_namespaces;
  return `${ns.length === 1 ? "namespace" : "namespaces"} ${ns.join(", ")}`;
}

/** Why the seat lacks its on-chain namespaces; null when they were read. */
export function seatsUnreadNote(s: SeatView): string | null {
  return s.seats_unread_reason === null
    ? null
    : `Could not read the namespaces that seat this operator: ${s.seats_unread_reason}`;
}

/** What the seat panel says first: where the operator stands, and the fix. */
export function seatLine(s: SeatView): SeatLine {
  const asOrigin = s.origin ? ` Origin for ${originNamespaces(s)}.` : "";
  switch (s.participation) {
    case "unregistered":
      return {
        text: "Not registered: the node takes no part in the network.",
        alert: true,
        fix: "decdn node register",
      };
    case "origin":
      return {
        text: `Origin for ${originNamespaces(s)}, not participating: participation is optional for an origin.`,
        alert: false,
        fix: null,
      };
    case "lapsed":
      return {
        text: "Lapsed: registered, but not participating this epoch.",
        alert: true,
        fix: "decdn node deposit fund, or decdn node deposit rejoin when the deposit covers an epoch",
      };
    case "no_run":
      return {
        text: "Registered, but not participating this epoch: lapsed, unless it is an origin.",
        alert: true,
        fix: null,
      };
    case "joining":
      return {
        text: `Joins at epoch ${s.participating_since ?? "?"}.${asOrigin}`,
        alert: s.low_deposit,
        fix: s.low_deposit ? "decdn node deposit fund" : null,
      };
    case "participating":
      return {
        text: `Participating since epoch ${s.participating_since ?? "?"}.${asOrigin}`,
        alert: s.low_deposit,
        fix: s.low_deposit ? "decdn node deposit fund" : null,
      };
  }
}
