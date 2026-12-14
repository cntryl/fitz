import { describe, expect, it } from "vite-plus/test";
import { recordHealth, type HealthSample } from "@/features/overview/health-history";
import { systemOverview } from "./page-smoke/fixtures";

const interval = 10_000;

function sampleAt(time: number) {
  return { ...systemOverview, fetchedAt: new Date(time).toISOString() };
}

describe("health history", () => {
  it("keeps at most the last 60 successful readings", () => {
    let history: readonly HealthSample[] = [];
    for (let i = 0; i <= 60; i++) {
      history = recordHealth(history, "1", sampleAt(i * interval), interval);
    }

    expect(history).toHaveLength(60);
    expect(history[0].time).toBe(interval);
    expect(history[59].time).toBe(60 * interval);
  });

  it("ignores repeated, older and invalid timestamps within a family", () => {
    const history = recordHealth([], "1", sampleAt(interval), interval);
    const invalid = { ...systemOverview, fetchedAt: "unknown" };

    for (const snapshot of [sampleAt(interval), sampleAt(0), invalid]) {
      expect(recordHealth(history, "1", snapshot, interval)).toBe(history);
    }
  });

  it("starts a new series on a family change even with a cached timestamp", () => {
    const previous = recordHealth([], "1", sampleAt(interval), interval);
    const next = recordHealth(previous, "2", sampleAt(0), interval);

    expect(next).toMatchObject([{ family: "2", time: 0 }]);
  });

  it("does not interpolate over a long pause in polling", () => {
    const before = recordHealth([], "1", sampleAt(0), interval);
    const after = recordHealth(before, "1", sampleAt(3 * interval), interval);

    expect(after).toMatchObject([{ time: 3 * interval }]);
  });
});
