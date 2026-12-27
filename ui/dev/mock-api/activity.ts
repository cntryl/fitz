import type { ActivityCoverage, FamilyActivity } from "@/adapters";
import type { MockDomainState } from "./scenarios.ts";

const traffic = {
  stream: [
    [1640, 2020],
    [1900, 2280],
    [1580, 1920],
    [2050, 2690],
    [2180, 2760],
    [2640, 3580],
  ],
  queue: [
    [500, 495],
    [490, 492],
    [570, 562],
    [510, 508],
    [650, 648],
    [744, 724],
  ],
  rpc: [
    [270, 268],
    [320, 319],
    [290, 289],
    [316, 314],
    [328, 324],
    [371, 367],
  ],
  kv: [
    [310, 1350],
    [342, 1620],
    [333, 1492],
    [400, 1680],
    [381, 1672],
    [425, 1780],
  ],
  notice: [
    [78, 450],
    [109, 650],
    [84, 512],
    [95, 555],
    [81, 481],
    [111, 685],
  ],
  lease: [
    [32, 30],
    [28, 27],
    [45, 42],
    [49, 47],
    [55, 54],
    [76, 72],
  ],
  schedule: [
    [15, 15],
    [9, 9],
    [18, 18],
    [23, 22],
    [20, 18],
    [29, 26],
  ],
} as const;

export function familyActivity(family: number, state: MockDomainState = "healthy"): FamilyActivity {
  const end = Math.floor(Date.now() / 5000) * 5000;
  const coverage: ActivityCoverage = state === "chaos" ? "interrupted" : "complete";
  function series<T>(
    counts: readonly (readonly [number, number])[],
    pair: (first: number, second: number) => T,
  ) {
    return {
      coverage,
      buckets: counts.map(([first, second], index) =>
        state === "chaos" && index === 3
          ? null
          : state === "idle"
            ? pair(0, 0)
            : pair(first, second),
      ),
    };
  }

  return {
    route_family: family,
    as_of: new Date(end).toISOString(),
    bucket_seconds: 300,
    domains: {
      stream: series(traffic.stream, (written, read) => ({ written, read })),
      queue: series(traffic.queue, (enqueued, completed) => ({ enqueued, completed })),
      rpc: series(traffic.rpc, (accepted, completed) => ({ accepted, completed })),
      kv: series(traffic.kv, (writes, reads) => ({ writes, reads })),
      notice: series(traffic.notice, (published, fanout) => ({ published, fanout })),
      lease: series(traffic.lease, (acquired, released) => ({ acquired, released })),
      schedule: series(traffic.schedule, (claimed, confirmed) => ({ claimed, confirmed })),
    },
  };
}
