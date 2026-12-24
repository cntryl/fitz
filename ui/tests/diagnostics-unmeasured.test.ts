import { describe, expect, it } from "vite-plus/test";
import { buildDomainRows, sumMeasured } from "../src/features/diagnostics/diagnostics-console";
import type { SystemOverview } from "../src/features/system/system-models";
import { systemOverview } from "./page-smoke/fixtures";

const system = {
  unavailableFields: ["/domains/schedule/create_persistence_failures_total"],
} as unknown as SystemOverview;

describe("cumulative signals", () => {
  it("adds up the measured counters and marks the sum as incomplete", () => {
    const sum = sumMeasured(system, "schedule", {
      create_persistence_failures_total: 5,
      notify_failures_total: 2,
    });

    expect(sum).toEqual({ cumulativeFailures: 2, cumulativeIncomplete: true });
  });

  it("counts a failure once when the domain also counts its cause", () => {
    const { lease, notice, rpc, stream } = systemOverview.domains;
    const failing = {
      ...systemOverview,
      domains: {
        ...systemOverview.domains,
        lease: { ...lease, failureTotal: 6, invalidTokenRejectsTotal: 6 },
        notice: { ...notice, failureTotal: 2, wildcardLimitRejectsTotal: 2 },
        rpc: {
          ...rpc,
          failureTotal: 4,
          invalidSequenceErrorsForwardedTotal: 1,
          invalidSequenceResponsesTotal: 1,
          requestTimeoutsTotal: 3,
        },
        stream: { ...stream, appendConflictsTotal: 5, failureTotal: 5 },
      },
    } as unknown as SystemOverview;

    const rows = buildDomainRows(failing);

    const failures = Object.fromEntries(rows.map((row) => [row.domain, row.cumulativeFailures]));
    expect(failures).toMatchObject({ Lease: 6, Notice: 2, RPC: 4, Stream: 5 });
  });
});
