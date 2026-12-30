import { describe, expect, it } from "vitest";
import type {
  BundleCounts,
  EarningsPeriod,
  GatewayStatus,
  EndedPull,
  NodeSection,
  NodeState,
  PullFields,
  PullTarget,
  Pulls,
  RunningPull,
  SeatView,
} from "./api";
import {
  capabilities,
  earningsRows,
  gatewayLine,
  livePulls,
  gatewayShapeProblem,
  nodeView,
  partNote,
  partValue,
  pools,
  recentPulls,
  seatLine,
  seatsUnreadNote,
  severity,
  staleSecs,
  stalestSecs,
  unreadableView,
} from "./view";

const signer = "0xAbCdEf0000000000000000000000000000000001";
const pool = "0x" + "01".repeat(32);

function status(overrides: Partial<GatewayStatus> = {}): GatewayStatus {
  return {
    mode: "loopback",
    version: "0.3.0",
    started_unix: 0,
    uptime_secs: 0,
    listen: "127.0.0.1:8484",
    chain_id: 421614,
    payment_pool: "0x00",
    counters: {
      bytes_served: 0,
      requests_ok: 0,
      requests_not_found: 0,
      requests_refused: 0,
      requests_payment_required: 0,
      pull_failures_funding: 0,
      pull_failures_other: 0,
      pulls_active: 0,
      pointer_updates: 0,
      cache_hits: 0,
    },
    active_pulls: [],
    capabilities: [],
    pointers: null,
    pools: null,
    pool_error: null,
    ...overrides,
  };
}

const lane = (amount: number, bytes: number, provider = "0xbb") => ({
  voucher_signer: signer,
  provider,
  last_amount_micro_usdc: amount,
  last_bytes_delivered: bytes,
});

describe("pools", () => {
  it("takes headroom as the deposit less the whole pool's spend", () => {
    const rows = pools(
      status({
        pools: {
          pools: {
            pools: [
              {
                pool_id: pool,
                chain_id: 421614,
                payment_pool: "0x00",
                owner: signer,
                token: "0xcc",
                deposit_micro_usdc: 10_000_000,
                // More than the lanes' 1_000: another signer redeemed too.
                spent_micro_usdc: 9_000_000,
                lanes: [lane(1_000, 10)],
              },
            ],
            skipped: [],
          },
          delegate_lanes: [],
        },
      }),
    );
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      headroom: 1_000_000,
      used: 0.9,
      severity: "warning",
    });
  });

  it("never reads a negative headroom", () => {
    const rows = pools(
      status({
        pools: {
          pools: {
            pools: [
              {
                pool_id: pool,
                chain_id: 1,
                payment_pool: "0x00",
                owner: signer,
                token: "0xcc",
                deposit_micro_usdc: 5,
                spent_micro_usdc: 9,
                lanes: [],
              },
            ],
            skipped: [],
          },
          delegate_lanes: [],
        },
      }),
    );
    expect(rows[0]?.headroom).toBe(0);
    expect(rows[0]?.used).toBe(1);
  });
});

describe("capabilities", () => {
  it("takes the spend of the capability's signer and pool against its cap", () => {
    const rows = capabilities(
      status({
        active_pulls: [
          {
            hash: "ab",
            namespace: null,
            range: null,
            payer: { signer: signer.toLowerCase(), pool },
            since_secs: 1,
            delivered_bytes: 0,
          },
          {
            hash: "cd",
            namespace: null,
            range: null,
            payer: { signer: "0x99", pool },
            since_secs: 1,
            delivered_bytes: 0,
          },
        ],
        capabilities: [
          {
            cap: 4_000,
            expiry: 2_000_000_000,
            pool,
            signer,
            spent: false,
          },
        ],
        pools: {
          pools: { pools: [], skipped: [] },
          delegate_lanes: [
            // Addresses compare whatever their case.
            {
              signer: signer.toLowerCase(),
              pool_id: pool,
              // spent_micro_usdc (3_500) runs ahead of the stored lanes
              // (3_000): it counts the pull in flight.
              lanes: [lane(1_000, 100), lane(2_000, 200, "0xcc")],
              spent_micro_usdc: 3_500,
              bytes_delivered: 350,
            },
            {
              signer: "0x99",
              pool_id: pool,
              lanes: [lane(500, 5)],
              spent_micro_usdc: 500,
              bytes_delivered: 5,
            },
          ],
        },
      }),
    );
    expect(rows[0]).toMatchObject({
      spentMicro: 3_500,
      bytes: 350,
      used: 0.875,
      inFlight: 1,
    });
  });

  it("knows nothing of the spend when the store could not be read", () => {
    const rows = capabilities(
      status({
        capabilities: [
          {
            cap: 1,
            expiry: 0,
            pool,
            signer,
            spent: true,
          },
        ],
      }),
    );
    expect(rows[0]?.spentMicro).toBeNull();
    expect(rows[0]?.used).toBeNull();
  });
});

describe("severity", () => {
  it("steps up at 80% and 95%", () => {
    expect(severity(0.5)).toBe("ok");
    expect(severity(0.8)).toBe("warning");
    expect(severity(0.95)).toBe("critical");
    expect(severity(null)).toBe("ok");
  });
});

type Overrides = Partial<Omit<PullFields, "kind">>;

function fields(
  overrides: Overrides = {},
  target: PullTarget = { kind: "blob" },
): PullFields {
  return {
    uri: "decdn:aa",
    output: "out",
    pid: 7,
    started_unix_ms: 1_000_000,
    updated_unix_ms: 1_030_000,
    received_bytes: 0,
    downloaded_bytes: 0,
    resumed_bytes: 0,
    reused_bytes: 0,
    expected_bytes: null,
    paid: { amount_micro_usdc: 0, bytes: 0 },
    nodes: [],
    stale: false,
    ...overrides,
    ...target,
  };
}

const record = (
  overrides: Overrides = {},
  target?: PullTarget,
): RunningPull => ({
  ...fields(overrides, target),
  state: "running",
});

function pulls(overrides: Partial<Pulls> = {}): Pulls {
  return {
    dir: "/pulls",
    updated_unix_ms: 1_060_000,
    active: [],
    recent: [],
    unreadable: [],
    error: null,
    ...overrides,
  };
}

describe("livePulls", () => {
  it("reads progress against the expected size, and ages a run from the last read", () => {
    const rows = livePulls(
      pulls({
        active: [
          record(
            {
              received_bytes: 250,
              expected_bytes: 1_000,
              nodes: [
                { provider: "0xbb", amount_micro_usdc: 5, bytes: 9 },
                { provider: "0xcc", amount_micro_usdc: 5, bytes: 9 },
              ],
              paid: { amount_micro_usdc: 10, bytes: 18 },
            },
            {
              kind: "bundle",
              files_started: 4,
              files_landed: 3,
              counts: null,
            },
          ),
        ],
      }),
    );
    expect(rows[0]).toMatchObject({
      done: 0.25,
      files: "3 of 4 files",
      paidMicro: 10,
      nodes: 2,
      ageSecs: 60,
      stale: false,
    });
  });

  it("leaves a run of unknown size unmetered, and counts no files for one blob", () => {
    const rows = livePulls(pulls({ active: [record({ stale: true })] }));
    expect(rows[0]).toMatchObject({ done: null, files: null, stale: true });
  });

  it("keeps a resumed run's bar on its whole position, and names what it resumed", () => {
    const rows = livePulls(
      pulls({
        active: [
          record({
            received_bytes: 800,
            resumed_bytes: 300,
            expected_bytes: 1_000,
          }),
        ],
      }),
    );
    expect(rows[0]).toMatchObject({ done: 0.8, received: 800, resumed: 300 });
  });
});

const COUNTS: BundleCounts = {
  fetched: 0,
  linked: 0,
  skipped: 0,
  reused: 0,
  excluded: 0,
  failed: 0,
  not_run: 0,
};

function endedBundle(
  counts: BundleCounts | null,
  overrides: Overrides = {},
): EndedPull {
  return {
    ...fields(overrides, {
      kind: "bundle",
      files_started: 0,
      files_landed: 0,
      counts,
    }),
    state: "done",
    finished_unix_ms: 1_042_000,
  };
}

function endedEntry(counts: BundleCounts | null): EndedPull {
  return {
    ...fields({}, { kind: "entry", counts }),
    state: "done",
    finished_unix_ms: 1_042_000,
  };
}

describe("recentPulls", () => {
  it("names each outcome, and times a run to its end", () => {
    const rows = recentPulls(
      pulls({
        recent: [
          { ...fields(), state: "done", finished_unix_ms: 1_042_000 },
          {
            ...fields(),
            state: "failed",
            finished_unix_ms: 1_005_000,
            error: "no node holds the blob",
          },
          {
            ...fields(),
            state: "gave_up",
            finished_unix_ms: 1_090_000,
            error: "no progress",
          },
          { ...fields(), state: "interrupted", finished_unix_ms: 1_001_000 },
        ] satisfies EndedPull[],
      }),
    );
    expect(rows.map((r) => [r.outcome, r.tone, r.error])).toEqual([
      ["✓ Done", "ok", null],
      ["⛔ Failed", "critical", "no node holds the blob"],
      ["⚠ Gave up", "critical", "no progress"],
      ["Interrupted", "muted", null],
    ]);
    expect(rows.map((r) => r.durationSecs)).toEqual([42, 5, 90, 1]);
  });

  it("names a skip-only bundle run's counts, so it does not read as one that did nothing", () => {
    const [row] = recentPulls(
      pulls({
        recent: [endedBundle({ ...COUNTS, skipped: 11, excluded: 9 })],
      }),
    );
    expect(row).toMatchObject({ outcome: "✓ Done", downloaded: 0 });
    expect(row?.counts).toEqual([
      { text: "11 skipped", critical: false },
      { text: "9 excluded", critical: false },
    ]);
  });

  it("names a skip-only entry run's outcome, so it does not read as one that did nothing", () => {
    const [row] = recentPulls(
      pulls({ recent: [endedEntry({ ...COUNTS, skipped: 1 })] }),
    );
    expect(row).toMatchObject({ outcome: "✓ Done", downloaded: 0 });
    expect(row?.counts).toEqual([{ text: "1 skipped", critical: false }]);
  });

  it("names failed and not-run entries in the critical tone, in the summary's order", () => {
    const [row] = recentPulls(
      pulls({
        recent: [
          endedBundle({
            ...COUNTS,
            not_run: 4,
            failed: 1,
            linked: 2,
            fetched: 3,
          }),
        ],
      }),
    );
    expect(row?.counts).toEqual([
      { text: "3 fetched", critical: false },
      { text: "2 linked", critical: false },
      { text: "1 failed", critical: true },
      { text: "4 not run", critical: true },
    ]);
  });

  it("names a run whose every file was reused from disk, not nothing to fetch", () => {
    const [row] = recentPulls(
      pulls({
        recent: [endedBundle({ ...COUNTS, reused: 3 }, { reused_bytes: 900 })],
      }),
    );
    expect(row?.counts).toEqual([{ text: "3 reused", critical: false }]);
    expect(row).toMatchObject({ downloaded: 0, reused: 900 });
  });

  it("says a bundle run with every count zero had nothing to fetch", () => {
    const [row] = recentPulls(pulls({ recent: [endedBundle(COUNTS)] }));
    expect(row?.counts).toEqual([
      { text: "nothing to fetch", critical: false },
    ]);
  });

  it("names no counts for a blob run, or a run that ended before its summary or streamed to stdout", () => {
    const rows = recentPulls(
      pulls({
        recent: [
          endedBundle(null),
          endedEntry(null),
          { ...fields(), state: "done", finished_unix_ms: 1_042_000 },
        ],
      }),
    );
    expect(rows.map((r) => r.counts)).toEqual([null, null, null]);
  });

  it("shows a run's downloaded, resumed and reused bytes apart, as its record splits them", () => {
    const [row] = recentPulls(
      pulls({
        recent: [
          endedBundle(null, {
            received_bytes: 2_900,
            downloaded_bytes: 1_700,
            resumed_bytes: 1_100,
            reused_bytes: 100,
          }),
        ],
      }),
    );
    expect(row).toMatchObject({
      downloaded: 1_700,
      resumed: 1_100,
      reused: 100,
      counts: null,
    });
  });
});

describe("unreadableView", () => {
  it("lists the first few unreadable files, and says how many more", () => {
    const unreadable = Array.from({ length: 7 }, (_, i) => ({
      path: `/pulls/${i}.json`,
      error: "EOF while parsing",
    }));
    const view = unreadableView(pulls({ unreadable }));
    expect(view.count).toBe(7);
    expect(view.shown.map((u) => u.path)).toEqual(
      unreadable.slice(0, 5).map((u) => u.path),
    );
    expect(view.more).toBe(2);
  });

  it("lists every file when there are few", () => {
    const unreadable = [{ path: "/pulls/1.json", error: "missing field" }];
    expect(unreadableView(pulls({ unreadable }))).toEqual({
      count: 1,
      shown: unreadable,
      more: 0,
    });
  });
});

describe("gatewayLine", () => {
  const url = "http://127.0.0.1:8484/";
  it("says why no gateway panel shows, and nothing once it is up", () => {
    const base = { url, updated_unix_ms: 1 };
    expect(gatewayLine({ ...base, state: "absent" })).toBe(
      `No gateway at ${url}.`,
    );
    expect(gatewayLine({ ...base, state: "error", message: "502" })).toContain(
      "502",
    );
    expect(gatewayLine({ ...base, state: "up", status: status() })).toBeNull();
  });
});

const waiting = { updated_unix_ms: null, state: "waiting" } as const;

function node(
  state: NodeState,
  overrides: { health?: NodeSection["health"] } = {},
): NodeSection {
  return {
    admin_url: "http://127.0.0.1:9191",
    metrics_url: "http://127.0.0.1:9090/metrics",
    ...state,
    health: waiting,
    status: waiting,
    metrics: waiting,
    lanes: waiting,
    earnings: waiting,
    pools: waiting,
    seat: waiting,
    ...overrides,
  };
}

describe("nodeView", () => {
  it("shows no panels while no node answers", () => {
    expect(nodeView(node({ state: "absent" }))).toEqual({
      line: "No node at http://127.0.0.1:9191.",
      alert: false,
      panels: false,
    });
    expect(nodeView(node({ state: "waiting" })).panels).toBe(false);
  });

  it("keeps the panels on a failed health read, with its message above them", () => {
    const view = nodeView(
      node(
        { state: "error", message: "did not respond within 3000ms" },
        // Its own message, which the view does not read.
        { health: { updated_unix_ms: 1, state: "error", message: "other" } },
      ),
    );
    expect(view).toEqual({
      line: "The node's health read failed: did not respond within 3000ms",
      alert: true,
      panels: true,
    });
  });

  it("says nothing above the panels of a node that answers", () => {
    expect(nodeView(node({ state: "up" }))).toEqual({
      line: null,
      alert: false,
      panels: true,
    });
  });
});

describe("staleSecs and stalestSecs", () => {
  const now = 1_000_000;

  it("flag a read older than three of its polls, in seconds", () => {
    expect(staleSecs(now - 6_000, now, 2_000)).toBeNull();
    expect(staleSecs(now - 6_001, now, 2_000)).toBe(6.001);
    expect(staleSecs(now - 40_000, now, 15_000)).toBeNull();
    expect(staleSecs(now - 50_000, now, 15_000)).toBe(50);
  });

  it("flag nothing before the first read", () => {
    expect(staleSecs(null, now, 1_000)).toBeNull();
  });

  it("take the stalest of several reads", () => {
    const at = (ms: number | null) => ({ updated_unix_ms: ms });
    expect(stalestSecs([at(now), at(null)], now, 2_000)).toBeNull();
    expect(
      stalestSecs([at(now - 10_000), at(now - 20_000), at(now)], now, 2_000),
    ).toBe(20);
  });
});

describe("gatewayShapeProblem", () => {
  it("passes a gateway body the panels can read", () => {
    expect(gatewayShapeProblem(status())).toBeNull();
  });

  it("names what a body of another shape lacks", () => {
    expect(gatewayShapeProblem("busy")).toBe("the body is not an object");
    expect(gatewayShapeProblem({ ...status(), mode: "other" })).toBe(
      "it names no mode",
    );
    expect(gatewayShapeProblem({ ...status(), counters: null })).toBe(
      "it has no counters",
    );
    expect(gatewayShapeProblem({ ...status(), capabilities: undefined })).toBe(
      "capabilities is not a list",
    );
    expect(gatewayShapeProblem({ ...status(), pointers: {} })).toBe(
      "pointers is not a list",
    );
    expect(gatewayShapeProblem({ ...status(), pools: { pools: [] } })).toBe(
      "pools is not a pool snapshot",
    );
  });
});

describe("partNote and partValue", () => {
  it("tell a feature the node runs without from a failed read", () => {
    expect(
      partNote({ updated_unix_ms: 1, state: "unconfigured", message: "off" }),
    ).toEqual({ text: "off", alert: false });
    expect(
      partNote({ updated_unix_ms: 1, state: "error", message: "timeout" }),
    ).toEqual({ text: "timeout", alert: true });
    expect(partNote(waiting)?.alert).toBe(false);
    expect(partNote({ updated_unix_ms: 1, state: "ok", value: 3 })).toBeNull();
  });

  it("give a read's value only once it has one", () => {
    expect(partValue({ updated_unix_ms: 1, state: "ok", value: 3 })).toBe(3);
    expect(partValue(waiting)).toBeNull();
  });
});

describe("seatLine", () => {
  const seat: SeatView = {
    operator: "0xb2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2",
    registered: true,
    participation: "participating",
    participating: true,
    lapsed: false,
    origin: false,
    backed_namespaces: [],
    seated_namespaces: [],
    seats_unread_reason: null,
    participating_since: 2960,
    deposit_base: "1300250000000000000000",
    rate_base: "500000000000000000",
    burn_per_epoch_base: "50000000000000000000",
    epochs_left: 26,
    low_deposit: false,
    effective_mbps: 100,
    declared_mbps: 100,
    floor_mbps: 50,
  };

  it("needs no fix for a funded participant", () => {
    expect(seatLine(seat)).toEqual({
      text: "Participating since epoch 2960.",
      alert: false,
      fix: null,
    });
  });

  it("asks for a top-up when the deposit runs low", () => {
    const low = seatLine({ ...seat, epochs_left: 3, low_deposit: true });
    expect(low.alert).toBe(true);
    expect(low.fix).toBe("decdn node deposit fund");
  });

  it("names fund and rejoin for a lapse", () => {
    const lapsed = seatLine({
      ...seat,
      participation: "lapsed",
      participating: false,
      lapsed: true,
      participating_since: null,
    });
    expect(lapsed.alert).toBe(true);
    expect(lapsed.fix).toContain("decdn node deposit fund");
    expect(lapsed.fix).toContain("decdn node deposit rejoin");
  });

  it("names register for an unregistered operator", () => {
    const none = seatLine({
      ...seat,
      registered: false,
      participation: "unregistered",
      participating: false,
      participating_since: null,
    });
    expect(none.alert).toBe(true);
    expect(none.fix).toBe("decdn node register");
  });

  it("names the epoch a joining operator starts", () => {
    const joining = seatLine({
      ...seat,
      participation: "joining",
      participating: false,
      participating_since: 2961,
    });
    expect(joining.text).toBe("Joins at epoch 2961.");
    expect(joining.alert).toBe(false);
  });

  it("names an origin with no run without an alert or a fix", () => {
    const origin = seatLine({
      ...seat,
      participation: "origin",
      participating: false,
      origin: true,
      backed_namespaces: [7],
      seated_namespaces: [7],
      participating_since: null,
      deposit_base: "0",
      epochs_left: 0,
    });
    expect(origin.alert).toBe(false);
    expect(origin.fix).toBeNull();
    expect(origin.text).toContain("Origin for namespace 7");
    expect(origin.text).toContain("optional");
  });

  it("names the namespaces of an origin that also participates", () => {
    const both = seatLine({
      ...seat,
      origin: true,
      backed_namespaces: [3],
      seated_namespaces: [3, 4],
    });
    expect(both.text).toBe(
      "Participating since epoch 2960. Origin for namespaces 3, 4.",
    );
    expect(both.alert).toBe(false);
  });

  it("does not call an operator lapsed while its seats are unread", () => {
    const unread: SeatView = {
      ...seat,
      participation: "no_run",
      participating: false,
      participating_since: null,
      seated_namespaces: null,
      seats_unread_reason: "timed out",
    };
    const line = seatLine(unread);
    expect(line.alert).toBe(true);
    expect(line.text).toContain("unless it is an origin");
    expect(line.fix).toBeNull();
    expect(seatsUnreadNote(unread)).toContain("timed out");
    expect(seatsUnreadNote(seat)).toBeNull();
  });

  it("names the backed namespaces of an origin whose seats are unread", () => {
    const origin = seatLine({
      ...seat,
      participation: "origin",
      participating: false,
      origin: true,
      backed_namespaces: [7],
      seated_namespaces: null,
      seats_unread_reason: "timed out",
      participating_since: null,
    });
    expect(origin.text).toContain("Origin for namespace 7");
  });
});

describe("earningsRows", () => {
  const period = (from_unix: number): EarningsPeriod => ({
    from_unix,
    net_micro_usdc: 0,
    gross_micro_usdc: 0,
    bytes_settled: 0,
    settlements: 0,
  });

  it("lists the standard periods, then the one a request asked for", () => {
    const rows = earningsRows({
      operator_address: null,
      covered_from_unix: 0,
      last_24h: period(1),
      last_7d: period(2),
      since_ledger_start: period(0),
      since: period(1_793_000_000),
      last_settlement: null,
      pending: null,
      pools: [],
    });
    expect(rows.map((r) => r.label)).toEqual([
      "Last 24 h",
      "Last 7 days",
      "Since the ledger started",
      "Since 2026-10-26",
    ]);
  });
});
