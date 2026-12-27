import type { ActivityCoverage, FamilyActivity } from "@/adapters";
import type { DomainSegment } from "@/shared/navigation/domains";
import type { DeepReadonly } from "@/shared/types";

export const windows = [5, 10, 30] as const;
export type ActivityWindow = (typeof windows)[number];
type Pair = readonly [number, number];

export interface ActivityRow {
  readonly labels: readonly [string, string];
  readonly unit: string;
  readonly coverage: ActivityCoverage;
  readonly buckets: readonly (Pair | null)[];
}

function series<T>(
  labels: readonly [string, string],
  unit: string,
  data: { readonly coverage: ActivityCoverage; readonly buckets: readonly (T | null)[] },
  pair: (value: T) => Pair,
): ActivityRow {
  return {
    labels,
    unit,
    coverage: data.coverage,
    buckets: data.buckets.map((value) => (value === null ? null : pair(value))),
  };
}

export function mapActivity(data: DeepReadonly<FamilyActivity>) {
  const { domains } = data;
  const rows = {
    stream: series(["Written", "Read"], "events", domains.stream, (bucket) => [
      bucket.written,
      bucket.read,
    ]),
    queue: series(["Enqueued", "Completed"], "messages", domains.queue, (bucket) => [
      bucket.enqueued,
      bucket.completed,
    ]),
    rpc: series(["Accepted", "Completed"], "requests", domains.rpc, (bucket) => [
      bucket.accepted,
      bucket.completed,
    ]),
    kv: series(["Writes", "Reads"], "operations", domains.kv, (bucket) => [
      bucket.writes,
      bucket.reads,
    ]),
    notice: series(["Published", "Fanout"], "notices", domains.notice, (bucket) => [
      bucket.published,
      bucket.fanout,
    ]),
    lease: series(["Acquired", "Released"], "leases", domains.lease, (bucket) => [
      bucket.acquired,
      bucket.released,
    ]),
    schedule: series(["Claimed", "Confirmed"], "fire claims", domains.schedule, (bucket) => [
      bucket.claimed,
      bucket.confirmed,
    ]),
  } satisfies Record<DomainSegment, ActivityRow>;
  return { family: data.route_family, asOf: data.as_of, rows };
}

export type ActivityReport = ReturnType<typeof mapActivity>;

export function windowTotals(row: ActivityRow, minutes: ActivityWindow): Pair | null {
  const groups = minutes / 5;
  const recent = row.buckets.slice(-groups);
  if (recent.length !== groups) return null;
  let first = 0;
  let second = 0;
  for (const pair of recent) {
    if (!pair) return null;
    first += pair[0];
    second += pair[1];
  }
  return [first, second];
}
