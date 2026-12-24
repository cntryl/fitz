import { describe, expect, it } from "vite-plus/test";
import { mapStructuredMetrics } from "@/features/metrics/metrics-mappers";
import {
  appendTopologyTrendPoint,
  defaultTopologySelectionId,
  laneTrendDirection,
  mapMessagingTopology,
  resolveTopologySelection,
  topologyScopeHref,
  topologyTrendDirection,
} from "@/features/topology/topology-mappers";
import { topologyDto } from "./fixtures/topology";

describe("Data query layer", () => {
  it("maps structured metrics into searchable families", () => {
    const mapped = mapStructuredMetrics({
      family: 7,
      generated_at: 123,
      samples: [
        {
          help: "RPC requests",
          kind: "counter",
          labels: { area: "api", realm: "prod" },
          name: "fitz_rpc_requests_total",
          value: 42,
        },
        {
          help: "Queue ready messages",
          kind: "gauge",
          labels: { area: "jobs", realm: "prod", resource: "emails" },
          name: "fitz_queue_ready",
          value: 7,
        },
      ],
      scope: "family",
    });

    expect(mapped.generatedAt).toBe(123);
    expect(mapped.scope).toBe("family");
    expect(mapped.families).toEqual([
      {
        help: "Queue ready messages",
        name: "fitz_queue_ready",
        samples: [
          {
            labels: { area: "jobs", realm: "prod", resource: "emails" },
            name: "fitz_queue_ready",
            value: 7,
          },
        ],
        type: "gauge",
      },
      {
        help: "RPC requests",
        name: "fitz_rpc_requests_total",
        samples: [
          {
            labels: { area: "api", realm: "prod" },
            name: "fitz_rpc_requests_total",
            value: 42,
          },
        ],
        type: "counter",
      },
    ]);
  });
  it("maps topology DTOs and derives selection links and trends", () => {
    const topology = mapMessagingTopology(topologyDto, "7");

    expect(topology.lanes[0].href).toBe("/admin/7/queue");
    expect(topology.connections.items[0].href).toBe("/admin/4/queue/prod/jobs/worker");
    expect(topology.lanes.map((entry) => entry.id)).toEqual([
      "queue",
      "rpc",
      "notice",
      "schedule",
      "stream",
      "lease",
      "kv",
    ]);
    expect(topology.sessionGroups[0].representativeSessions[0].routeFamily).toBe(4);
    expect(topology.connections.items[0].scope.routeFamily).toBe(4);
    expect(topologyScopeHref("queue", topology.connections.items[0].scope)).toBe(
      "/admin/4/queue/prod/jobs/worker",
    );
    expect(defaultTopologySelectionId(topology)).toBe("lane:queue");
    expect(resolveTopologySelection(topology, "lane:queue").title).toBe("QUEUE");

    const history = appendTopologyTrendPoint([], topology);
    const nextTopology = {
      ...topology,
      broker: {
        ...topology.broker,
        messagesPerSecond: 5,
      },
      generatedAt: "2026-05-21T13:10:10Z",
      lanes: topology.lanes.map((entry) =>
        entry.id === "queue"
          ? Object.assign({}, entry, {
              counters: [{ key: "pressure", label: "Pressure", value: 8 }],
            })
          : entry,
      ),
    };
    const nextHistory = appendTopologyTrendPoint(history, nextTopology);

    expect(topologyTrendDirection(nextHistory, "messagesPerSecond")).toBe("rising");
    expect(laneTrendDirection(nextHistory, "queue")).toBe("rising");
  });
});
