import { describe, expect, it } from "vite-plus/test";
import { serviceContractMocks } from "./service-contract/setup";

const mocks = serviceContractMocks();

describe("service endpoint contracts", () => {
  it("maps domain resource rollups without detail requests", async () => {
    const { mapInventoryResource } = await import("@/features/resource/resource-service");

    expect(
      mapInventoryResource({
        committed_event_count: 12,
        resource: "events",
        sessions_active: 1,
        size_bytes: 4096,
      }),
    ).toMatchObject({ committedEventCount: 12, sessionsActive: 1, sizeBytes: 4096 });
    expect(
      mapInventoryResource({
        requests_pending: 2,
        resource: "jobs",
        slowest_worker_average_latency_ms: null,
        workers_registered: 0,
      }),
    ).toMatchObject({
      requestsPending: 2,
      slowestWorkerAverageLatencyMs: null,
      workersRegistered: 0,
    });
    expect(mocks.apiv1.getStreamResource).not.toHaveBeenCalled();
    expect(mocks.apiv1.getRpcResource).not.toHaveBeenCalled();
  });

  it("loads KV inventory only at the requested level", async () => {
    const { resourceService } = await import("@/features/resource/resource-service");

    await expect(resourceService.getResourceInventory("kv")).resolves.toEqual({
      domain: "kv",
      realms: [{ realm: "default", areas: [] }],
    });
    expect(mocks.apiv1.listKvAreas).not.toHaveBeenCalled();
    expect(mocks.apiv1.listKvInventory).toHaveBeenCalledTimes(1);

    await expect(resourceService.getResourceInventory("kv", { realm: "default" })).resolves.toEqual(
      {
        domain: "kv",
        realms: [
          { realm: "default", areas: [{ area: "ops", resources: [], resourceEntries: [] }] },
        ],
      },
    );
    expect(mocks.apiv1.listKvInventory).toHaveBeenCalledTimes(2);

    await expect(
      resourceService.getResourceInventory("kv", { realm: "default", area: "ops" }),
    ).resolves.toEqual({
      domain: "kv",
      realms: [
        {
          areas: [
            {
              area: "ops",
              resourceEntries: [
                {
                  resource: "primary",
                },
              ],
              resources: ["primary"],
            },
          ],
          realm: "default",
        },
      ],
    });

    expect(mocks.apiv1.listKvRealms).not.toHaveBeenCalled();
    expect(mocks.apiv1.listKvAreas).not.toHaveBeenCalled();
    expect(mocks.apiv1.listKvInventory).toHaveBeenCalledTimes(3);
    expect(mocks.apiv1.listKvInventory).toHaveBeenCalledWith({
      params: { family: "1" },
      query: { area: "ops", realm: "default", after: undefined },
    });
  });
});

describe("service endpoint contracts: committed KV and queue resources", () => {
  it("loads committed KV exact key reads through the committed value endpoint", async () => {
    const { kvService } = await import("@/features/kv/kv-service");

    await expect(
      kvService.getCommittedValue(
        { area: "ops", realm: "default", resource: "primary", routeFamily: 7 },
        "user:1",
        "utf8",
      ),
    ).resolves.toMatchObject({
      found: true,
      routeFamily: 7,
      value: { utf8: "alice" },
    });

    expect(mocks.apiv1.getKvCommittedValue).toHaveBeenCalledWith({
      params: { area: "ops", family: "7", realm: "default", resource: "primary" },
      query: { key: "user:1", key_encoding: "utf8" },
    });
  });
  it("loads committed KV prefix scans through the prefix endpoint", async () => {
    const { kvService } = await import("@/features/kv/kv-service");

    await expect(
      kvService.scanCommittedPrefix(
        { area: "ops", realm: "default", resource: "primary", routeFamily: 7 },
        "user:",
        "utf8",
        25,
      ),
    ).resolves.toMatchObject({
      hasMore: false,
      items: [{ key: { utf8: "user:1" }, value: { utf8: "alice" } }],
      routeFamily: 7,
    });

    expect(mocks.apiv1.scanKvCommittedPrefix).toHaveBeenCalledWith({
      params: { area: "ops", family: "7", realm: "default", resource: "primary" },
      query: { key_encoding: "utf8", limit: 25, prefix: "user:" },
    });
  });
  it("loads queue resource detail from the expected queue resource endpoints", async () => {
    const { queueResourceService } = await import("@/features/queue/queue-resource-service");
    const { queueService } = await import("@/features/queue/queue-service");

    const resourceRef = {
      area: "ops",
      realm: "default",
      resource: "primary",
    };
    await queueResourceService.getResource(resourceRef);
    await queueResourceService.getInflight(resourceRef);
    await queueService.listDeadLetters(resourceRef);
    await queueResourceService.getTimeline(resourceRef);

    const params = { area: "ops", family: "1", realm: "default", resource: "primary" };
    expect(mocks.apiv1.getQueueResource).toHaveBeenCalledWith({ params });
    expect(mocks.apiv1.listQueueInflightEntries).toHaveBeenCalledWith({ params });
    expect(mocks.apiv1.listQueueDeadLetters).toHaveBeenCalledWith({ params });
    expect(mocks.apiv1.listQueueResourceEvents).toHaveBeenCalledWith({
      params,
      query: { limit: 8 },
    });
  });
  it("keeps queue resource detail available when timeline inspection fails", async () => {
    const { queueResourceService } = await import("@/features/queue/queue-resource-service");
    mocks.apiv1.listQueueResourceEvents.mockRejectedValueOnce(new Error("Timeline read failed"));

    await expect(
      queueResourceService.getResource({ area: "ops", realm: "default", resource: "primary" }),
    ).resolves.toMatchObject({ messagesReady: 3 });

    expect(mocks.apiv1.getQueueResource).toHaveBeenCalledTimes(1);
    expect(mocks.apiv1.listQueueResourceEvents).not.toHaveBeenCalled();
  });
});

describe("service endpoint contracts: queue and lease drill-down", () => {
  it("loads queue drill-down rollups from queue-specific endpoints", async () => {
    const { queueService } = await import("@/features/queue/queue-service");

    await expect(queueService.getOverview()).resolves.toMatchObject({
      realms: [{ realm: "default", status: "falling_behind", subscriptionsActive: 2 }],
    });
    await expect(queueService.getRealm("default")).resolves.toMatchObject({
      areas: [{ area: "ops" }],
      queues: [{ resource: "primary" }],
      realm: "default",
    });
    await expect(queueService.getArea("default", "ops")).resolves.toMatchObject({
      area: "ops",
      queues: [{ resource: "primary" }],
      realm: "default",
    });
    await expect(
      queueService.listInventory({ realm: "default", area: "ops" }),
    ).resolves.toMatchObject({
      realms: [
        {
          areas: [
            {
              resourceEntries: [
                {
                  messagesDeadLettered: 0,
                  messagesDelayed: 1,
                  messagesInflight: 2,
                  messagesReady: 3,
                  oldestBacklogAgeSeconds: 30,
                  resource: "primary",
                },
              ],
            },
          ],
        },
      ],
    });

    expect(mocks.apiv1.listQueueRealms).toHaveBeenCalledWith({ params: { family: "1" } });
    expect(mocks.apiv1.getQueueStats).toHaveBeenCalledWith({ params: { family: "1" } });
    expect(mocks.apiv1.getQueueRealm).toHaveBeenCalledWith({
      params: { family: "1", realm: "default" },
    });
    expect(mocks.apiv1.getQueueArea).toHaveBeenCalledWith({
      params: { area: "ops", family: "1", realm: "default" },
    });
  });
  it("loads lease overview and drill-down inventory through lease-specific scoped endpoints", async () => {
    const { leaseService } = await import("@/features/lease/lease-service");

    window.history.pushState({}, "", "/admin/9/lease");
    try {
      await expect(leaseService.getOverview()).resolves.toMatchObject({
        realms: [{ realm: "default" }],
      });
      await expect(leaseService.listRealmResources("default")).resolves.toMatchObject({
        realm: "default",
        areas: [{ area: "ops" }],
      });
      await expect(leaseService.listAreaResources("default", "ops")).resolves.toMatchObject({
        area: "ops",
        realm: "default",
      });
    } finally {
      window.history.pushState({}, "", "/");
    }

    expect(mocks.apiv1.listLeaseRealms).toHaveBeenCalledWith({ params: { family: "9" } });
    expect(mocks.apiv1.getLeaseStats).toHaveBeenCalledWith({ params: { family: "9" } });
    expect(mocks.apiv1.listLeaseAreas).toHaveBeenCalledWith({
      params: { family: "9", realm: "default" },
    });
    expect(mocks.apiv1.listLeaseResources).toHaveBeenCalledWith({
      params: { area: "ops", family: "9", realm: "default" },
    });
  });
});

describe("service endpoint contracts: lease ownership and comparisons", () => {
  it("loads lease ownership rows through the search endpoint with active route-family scope", async () => {
    const { leaseService } = await import("@/features/lease/lease-service");

    window.history.pushState({}, "", "/admin/11/lease/default/ops/primary");
    try {
      await leaseService.searchRows({
        area: "ops",
        limit: 10,
        realm: "default",
        resource: "primary",
      });
    } finally {
      window.history.pushState({}, "", "/");
    }

    expect(mocks.apiv1.searchLeaseOwnership).toHaveBeenCalledWith({
      params: { family: "11" },
      query: {
        area: "ops",
        limit: 10,
        owner: undefined,
        realm: "default",
        resource: "primary",
        state: undefined,
      },
    });
  });
  it("loads queue resource comparisons from the comparison endpoint", async () => {
    const { queueResourceService } = await import("@/features/queue/queue-resource-service");

    await queueResourceService.compareResource(
      { area: "ops", realm: "default", resource: "primary" },
      { area: "ops", family: 7, realm: "default", resource: "secondary" },
    );

    expect(mocks.apiv1.compareQueueResourceSnapshots).toHaveBeenCalledWith({
      params: { area: "ops", family: "1", realm: "default", resource: "primary" },
      query: {
        against_area: "ops",
        against_family: 7,
        against_realm: "default",
        against_resource: "secondary",
      },
    });
  });
});
