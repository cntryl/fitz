import { describe, expect, it } from "vite-plus/test";
import { buildOverviewStatus } from "../src/features/overview/overview-status";
import type { SystemOverview } from "../src/features/system/system-models";
import type { MessagingTopologyOverview } from "../src/features/topology/topology-models";
import { systemOverview } from "./page-smoke/fixtures";
import { topologyOverview } from "./fixtures/topology";

const system: SystemOverview = {
  ...systemOverview,
  broker: { connections: 1, messagesPerSecond: 0, realms: [], sessions: 1, uptimeSeconds: 0 },
  unavailableFields: ["/broker/messages_per_second", "/broker/uptime_seconds"],
};

describe("overview vitals", () => {
  it("does not show a zero for a value that was not measured", () => {
    const vitals = buildOverviewStatus({ system }).vitals;

    const shown = vitals
      .filter((vital) => vital.label === "Messages/sec" || vital.label === "Uptime")
      .map((vital) => vital.value);

    expect(shown).toEqual(["--", "--"]);
  });
});

describe("overview vitals of a family topology", () => {
  it("does not show a zero for a broker total that was not measured", () => {
    const topology: MessagingTopologyOverview = {
      ...topologyOverview,
      broker: {
        connections: 1,
        messagesPerSecond: 0,
        realms: [],
        routerBackpressureTotal: 0,
        routerHighLaneBackpressureTotal: 0,
        sessions: 1,
        uptimeSeconds: 0,
      },
      lanes: [],
      unavailableFields: ["/broker/router_backpressure_total"],
    };

    const vitals = buildOverviewStatus({ topology }).vitals;

    expect(vitals.find((vital) => vital.label === "Router pressure")?.value).toEqual("--");
  });
});
