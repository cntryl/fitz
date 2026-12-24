import type { MessagingTopology } from "@/adapters";
import { hasText } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";

type Lane = MessagingTopology["lanes"][number];

/** Counters that are a cause when above zero now, rather than totals. */
const PENDING_NOW: Record<string, string[]> = {
  queue: ["ready", "delayed", "pending", "dead_letters"],
  rpc: ["pending"],
  lease: ["waiters"],
  schedule: ["pending_claims", "pending_ack_retries"],
};

export function lanesUnderPressure(
  lanes: DeepReadonly<readonly Lane[]>,
): readonly DeepReadonly<Lane>[] {
  return lanes.filter((lane) => lane.state === "pressure" || lane.state === "blocked");
}

/** Why the lane is under pressure, as far as the broker says. */
export function laneReasons(lane: DeepReadonly<Lane>): string[] {
  const pending = PENDING_NOW[lane.id] ?? [];
  const counters = lane.counters
    .filter(
      (counter) =>
        counter.value > 0 && (counter.key.startsWith("recent_") || pending.includes(counter.key)),
    )
    .map((counter) => `${counter.label}: ${counter.value}`);
  const bottleneck = lane.diagnostics.likely_bottleneck;

  return hasText(bottleneck) ? [bottleneck, ...counters] : counters;
}
