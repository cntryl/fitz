import { describe, expect, it } from "vite-plus/test";
import { sumMeasured } from "../src/features/diagnostics/diagnostics-console";
import type { SystemOverview } from "../src/features/system/system-models";
import { systemOverview } from "./page-smoke/fixtures";

const system: SystemOverview = {
  ...systemOverview,
  unavailableFields: ["/domains/schedule/create_persistence_failures_total"],
};

describe("cumulative signals", () => {
  it("adds up the measured counters and marks the sum as incomplete", () => {
    const sum = sumMeasured(system, "schedule", {
      create_persistence_failures_total: 5,
      notify_failures_total: 2,
    });

    expect(sum).toEqual({ cumulativeFailures: 2, cumulativeIncomplete: true });
  });
});
