import type { EarningsResponse, Part, SeatView } from "../api";
import { formatToken, formatUsdc } from "../format";
import { partValue, seatLine, seatsUnreadNote } from "../view";
import { Cell, PartPanel, Table } from "./Panel";

function Line(props: { s: SeatView }) {
  const line = seatLine(props.s);
  if (!line.alert) {
    return <p className="text-sm text-ink-2">{line.text}</p>;
  }
  return (
    <p role="alert" className="text-sm text-critical-ink">
      ⛔ {line.text}
      {line.fix ? (
        <>
          {" "}
          Run <code className="font-mono text-xs">{line.fix}</code>.
        </>
      ) : null}
    </p>
  );
}

function UnreadSeats(props: { s: SeatView }) {
  const note = seatsUnreadNote(props.s);
  return note === null ? null : (
    <p role="alert" className="text-sm break-words text-critical-ink">
      ⛔ {note}
    </p>
  );
}

/**
 * The operator's seat in the registry: its TOKEN deposit, the capacity burn
 * it pays each epoch, and whether it participates. An epoch is seven days,
 * so the USDC earned over the last seven days reads beside the burn.
 */
export function NodeSeat(props: {
  part: Part<SeatView>;
  earnings: Part<EarningsResponse>;
  stale: number | null;
}) {
  const earned = partValue(props.earnings)?.last_7d.net_micro_usdc;
  return (
    <PartPanel
      title="Seat"
      note="The TOKEN deposit and the capacity burn it pays, from the registry"
      part={props.part}
      stale={props.stale}
    >
      {(s) => (
        <div className="flex flex-col gap-3">
          <Line s={s} />
          <UnreadSeats s={s} />
          <Table head={["", "Per epoch", "Deposit", "Epochs left"]}>
            <tr>
              <Cell>Burn</Cell>
              <Cell>{formatToken(s.burn_per_epoch_base)} TOKEN</Cell>
              <Cell>{formatToken(s.deposit_base)} TOKEN</Cell>
              <Cell>{s.epochs_left ?? "unbounded"}</Cell>
            </tr>
            <tr>
              <Cell>Earned (last 7 days)</Cell>
              <Cell>
                {earned === undefined ? "n/a" : `${formatUsdc(earned)} USDC`}
              </Cell>
              <Cell>{""}</Cell>
              <Cell>{""}</Cell>
            </tr>
          </Table>
          <p className="text-sm text-ink-3 tabular-nums">
            {formatToken(s.rate_base)} TOKEN per Mbps this epoch, on{" "}
            {s.effective_mbps} Mbps paid ({s.declared_mbps} declared, floor{" "}
            {s.floor_mbps}).
          </p>
        </div>
      )}
    </PartPanel>
  );
}
