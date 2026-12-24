import { appendPlotRows, trimPlotRows } from "@askrjs/charts";
import type { SystemOverview } from "@/features/system/system-models";
import { lastOf } from "@/shared/arrays";
import type { DeepReadonly } from "@/shared/types";

export interface HealthSample {
  readonly family: string;
  readonly time: number;
  readonly backlog: number;
  readonly deadLetters: number;
  readonly pendingRpc: number;
  readonly sessions: number;
}

export function recordHealth(
  history: readonly HealthSample[],
  family: string,
  system: DeepReadonly<SystemOverview>,
  intervalMs: number,
): readonly HealthSample[] {
  const time = Date.parse(system.fetchedAt);
  const last = history.length > 0 ? lastOf(history) : undefined;
  const sameFamily = last?.family === family;
  if (!Number.isFinite(time)) return sameFamily ? history : [];
  if (sameFamily && time <= last.time) return history;

  // Do not draw a continuous line across a family switch or a gap in polling.
  const previous = sameFamily && time - last.time <= intervalMs * 2.5 ? history : [];
  const { queue, rpc } = system.domains;
  return trimPlotRows(
    appendPlotRows(previous, {
      family,
      time,
      backlog: queue.messagesPending,
      deadLetters: queue.messagesDeadLettered,
      pendingRpc: rpc.requestsPending,
      sessions: system.broker.sessions,
    }),
    60,
  );
}
