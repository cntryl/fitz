import { describe, expect, it } from "vite-plus/test";
import { serviceContractMocks } from "./service-contract/setup";

const mocks = serviceContractMocks();
const params = (value: Readonly<Record<string, unknown>>) => ({ params: value });
const paramsQuery = (
  paramsValue: Readonly<Record<string, unknown>>,
  query: Readonly<Record<string, unknown>>,
) => ({
  params: paramsValue,
  query,
});

describe("service endpoint contracts", () => {
  it("loads stream records through route-family scoped stream endpoints", async () => {
    const { streamService } = await import("@/features/stream/stream-service");

    await streamService.searchRecords({
      area: "ops",
      discriminator: "invoice",
      fromOffset: 3,
      limit: 10,
      realm: "default",
      resource: "events",
      routeFamily: 7,
    });
    await streamService.readResourceRecords({
      area: "ops",
      discriminator: "invoice",
      fromOffset: 0,
      limit: 10,
      realm: "default",
      resource: "events",
      routeFamily: 7,
    });

    expect(mocks.apiv1.searchStreamRecords).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          discriminator: "invoice",
          from_offset: 3,
          limit: 10,
          realm: "default",
          resource: "events",
        },
      ),
    );
    expect(mocks.apiv1.readStreamResourceRecords).toHaveBeenCalledWith(
      paramsQuery(
        { area: "ops", family: "7", realm: "default", resource: "events" },
        {
          discriminator: "invoice",
          from_offset: 0,
          limit: 10,
        },
      ),
    );
  });
  it("loads schedule execution and missed handoff observations through schedule endpoints", async () => {
    const { scheduleService } = await import("@/features/schedule/schedule-service");

    await scheduleService.listExecutionObservations({
      area: "ops",
      limit: 10,
      realm: "default",
      resource: "reconcile",
      routeFamily: 7,
    });
    await scheduleService.searchMissedHandoffs({
      area: "ops",
      limit: 10,
      realm: "default",
      resource: "reconcile",
      routeFamily: 7,
    });

    expect(mocks.apiv1.listScheduleExecutionObservations).toHaveBeenCalledWith(
      paramsQuery(
        { area: "ops", family: "7", realm: "default", resource: "reconcile" },
        {
          limit: 10,
          offset: 0,
        },
      ),
    );
    expect(mocks.apiv1.searchScheduleMissedHandoffs).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          limit: 10,
          realm: "default",
          resource: "reconcile",
        },
      ),
    );
  });
});

describe("service endpoint contracts: schedules", () => {
  it("triggers a schedule now with the exact route-family path parameters", async () => {
    const { scheduleService } = await import("@/features/schedule/schedule-service");

    await scheduleService.runScheduleNow({
      area: "ops",
      operation: "ReconcileInvoice",
      realm: "default",
      resource: "reconcile",
      routeFamily: 7,
    });

    expect(mocks.apiv1.runScheduleNow).toHaveBeenCalledWith(
      params({
        area: "ops",
        family: "7",
        operation: "ReconcileInvoice",
        realm: "default",
        resource: "reconcile",
      }),
    );
  });
  it("loads schedule hierarchy and resource detail through schedule endpoints", async () => {
    const { scheduleService } = await import("@/features/schedule/schedule-service");

    await scheduleService.listScheduleAreas("default");
    await scheduleService.listScheduleResources("default", "ops");
    await scheduleService.getScheduleResource({
      area: "ops",
      limit: 10,
      realm: "default",
      resource: "reconcile",
      routeFamily: 7,
    });

    expect(mocks.apiv1.listScheduleAreas).toHaveBeenCalledWith(
      params({ family: "1", realm: "default" }),
    );
    expect(mocks.apiv1.listScheduleResources).toHaveBeenCalledWith(
      params({ area: "ops", family: "1", realm: "default" }),
    );
    expect(mocks.apiv1.getScheduleResource).toHaveBeenCalledWith(
      params({ area: "ops", family: "7", realm: "default", resource: "reconcile" }),
    );
    expect(mocks.apiv1.listScheduleExecutionObservations).toHaveBeenCalledWith(
      paramsQuery(
        { area: "ops", family: "7", realm: "default", resource: "reconcile" },
        { limit: 10, offset: 0 },
      ),
    );
    expect(mocks.apiv1.searchScheduleMissedHandoffs).not.toHaveBeenCalled();
  });
  it("loads only operation-scoped observations for schedule operation detail", async () => {
    const { scheduleService } = await import("@/features/schedule/schedule-service");

    await scheduleService.getScheduleOperation({
      area: "ops",
      limit: 10,
      operation: "handoff",
      realm: "default",
      resource: "reconcile",
      routeFamily: 7,
    });

    expect(mocks.apiv1.listScheduleExecutionObservations).toHaveBeenCalledWith(
      paramsQuery(
        { area: "ops", family: "7", realm: "default", resource: "reconcile" },
        { limit: 10, offset: 0, operation: "handoff" },
      ),
    );
    expect(mocks.apiv1.searchScheduleMissedHandoffs).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          limit: 10,
          operation: "handoff",
          realm: "default",
          resource: "reconcile",
        },
      ),
    );
    expect(mocks.apiv1.getScheduleResource).not.toHaveBeenCalled();
  });
});

describe("service endpoint contracts: lease and communication", () => {
  it("loads lease ownership searches through the lease search endpoint", async () => {
    const { leaseService } = await import("@/features/lease/lease-service");

    await leaseService.searchOwnership({
      area: "ops",
      limit: 10,
      owner: "worker-1",
      realm: "default",
      resource: "settlement",
      routeFamily: 7,
      state: "contention",
    });

    expect(mocks.apiv1.searchLeaseOwnership).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          limit: 10,
          owner: "worker-1",
          realm: "default",
          resource: "settlement",
          state: "contention",
        },
      ),
    );
  });
  it("loads communication evidence through notice delivery and RPC call endpoints", async () => {
    const { noticeService } = await import("@/features/notice/notice-service");
    const { rpcService } = await import("@/features/rpc/rpc-service");

    await noticeService.searchDeliveries({
      area: "ops",
      limit: 10,
      query: "events",
      realm: "default",
      resource: "events",
      routeFamily: 7,
    });
    await rpcService.searchCalls({
      area: "ops",
      correlationId: "corr-1",
      limit: 10,
      operation: "sync",
      query: "profile",
      realm: "default",
      resource: "profile",
      routeFamily: 7,
    });

    expect(mocks.apiv1.searchNoticeDeliveries).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          limit: 10,
          q: "events",
          realm: "default",
          resource: "events",
        },
      ),
    );
    expect(mocks.apiv1.searchRpcCalls).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          correlation_id: "corr-1",
          limit: 10,
          operation: "sync",
          q: "profile",
          realm: "default",
          resource: "profile",
        },
      ),
    );
  });
});

describe("service endpoint contracts: notice", () => {
  it("loads notice scoped inventory and operation delivery detail with route-family scope", async () => {
    const { noticeService } = await import("@/features/notice/notice-service");

    await noticeService.listNoticeAreas("default", {
      routeFamily: 7,
    });
    await noticeService.listNoticeResources("default", "ops", {
      routeFamily: 7,
    });
    await noticeService.searchResourceRows(
      {
        area: "ops",
        limit: 50,
        realm: "default",
        resource: "primary",
        routeFamily: 7,
      },
      {},
    );
    await noticeService.searchOperationRows(
      {
        area: "ops",
        limit: 25,
        operation: "GetStatus",
        realm: "default",
        resource: "primary",
        routeFamily: 7,
      },
      {},
    );

    expect(mocks.apiv1.listNoticeAreas).toHaveBeenCalledWith(
      params({ family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.listNoticeResources).toHaveBeenCalledWith(
      params({ area: "ops", family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.searchNoticeDeliveries).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          limit: 50,
          q: undefined,
          realm: "default",
          resource: "primary",
        },
      ),
    );
    expect(mocks.apiv1.searchNoticeDeliveries).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          limit: 25,
          q: "GetStatus",
          realm: "default",
          resource: "primary",
        },
      ),
    );
  });
});

describe("service endpoint contracts: RPC", () => {
  it("loads RPC scoped inventory, resource operations, and operation evidence", async () => {
    const { rpcService } = await import("@/features/rpc/rpc-service");

    window.history.pushState({}, "", "/admin/7/rpc/default/ops/primary/GetStatus");
    try {
      await rpcService.listRpcAreas("default");
      await rpcService.listRpcResources("default", "ops");
      await rpcService.getResourceOperations("default", "ops", "primary");
      await rpcService.getOperationView({
        area: "ops",
        limit: 25,
        operation: "GetStatus",
        realm: "default",
        resource: "primary",
        routeFamily: 7,
      });
    } finally {
      window.history.pushState({}, "", "/");
    }

    expect(mocks.apiv1.listRpcAreas).toHaveBeenCalledWith(
      params({ family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.listRpcResources).toHaveBeenCalledWith(
      params({ area: "ops", family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.getRpcResource).toHaveBeenCalledWith(
      params({ area: "ops", family: "7", realm: "default", resource: "primary" }),
    );
    expect(mocks.apiv1.getRpcOperation).toHaveBeenCalledWith(
      params({
        area: "ops",
        family: "7",
        operation: "GetStatus",
        realm: "default",
        resource: "primary",
      }),
    );
    expect(mocks.apiv1.searchRpcCalls).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          correlation_id: undefined,
          limit: 25,
          operation: "GetStatus",
          q: undefined,
          realm: "default",
          resource: "primary",
        },
      ),
    );
  });
});

describe("service endpoint contracts: RPC evidence", () => {
  it("uses complete RPC operation state when capped call evidence contains only pending rows", async () => {
    const { rpcService } = await import("@/features/rpc/rpc-service");
    mocks.apiv1.getRpcResource.mockResolvedValue({
      ok: true,
      status: 200,
      data: {
        area: "ops",
        operations: [
          {
            operation: "GetStatus",
            workers_registered: 2,
            requests_pending: 150,
            requests_handled_by_live_workers: 12,
            slowest_worker_average_latency_ms: 12,
          },
          {
            operation: "PendingOnly",
            workers_registered: 0,
            requests_pending: 1,
            requests_handled_by_live_workers: 0,
            slowest_worker_average_latency_ms: null,
          },
        ],
        realm: "default",
        resource: "primary",
        workers_registered: 2,
        requests_pending: 151,
      },
    });
    mocks.apiv1.searchRpcCalls.mockResolvedValue({
      ok: true,
      status: 200,
      data: {
        limit: 100,
        observations: Array.from({ length: 100 }, (_, index) => ({
          correlation_id: `pending-${index}`,
          operation: "GetStatus",
          state: "pending",
        })),
        route_family: 7,
      },
    });
    const result = await rpcService.getResourceOperations("default", "ops", "primary", {
      routeFamily: 7,
    });

    expect(result.totalWorkers).toBe(2);
    expect(result.totalPendingRequests).toBe(151);
    expect(result.operations).toEqual([
      {
        averageLatencyMs: 12,
        operation: "GetStatus",
        pendingRequests: 150,
        requestsHandled: 12,
        workers: 2,
      },
      {
        averageLatencyMs: null,
        operation: "PendingOnly",
        pendingRequests: 1,
        requestsHandled: 0,
        workers: 0,
      },
    ]);
    expect(mocks.apiv1.searchRpcCalls).not.toHaveBeenCalled();
    expect(mocks.apiv1.getRpcOperation).not.toHaveBeenCalled();
  });
  it("keeps RPC call inspection requests within the documented limit", async () => {
    const { rpcService } = await import("@/features/rpc/rpc-service");

    await rpcService.searchCalls({ limit: 200, routeFamily: 7 });

    expect(mocks.apiv1.searchRpcCalls).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: undefined,
          correlation_id: undefined,
          limit: 100,
          operation: undefined,
          q: undefined,
          realm: undefined,
          resource: undefined,
        },
      ),
    );
  });
});

describe("service endpoint contracts: family scope", () => {
  it("keeps RPC operation detail and call evidence in the requested family", async () => {
    const { rpcService } = await import("@/features/rpc/rpc-service");

    window.history.pushState({}, "", "/admin/8/rpc/default/ops/primary/GetStatus");
    try {
      await rpcService.getOperationView({
        area: "ops",
        limit: 25,
        operation: "GetStatus",
        realm: "default",
        resource: "primary",
        routeFamily: 7,
      });
    } finally {
      window.history.pushState({}, "", "/");
    }

    expect(mocks.apiv1.getRpcOperation).toHaveBeenCalledWith(
      params({
        area: "ops",
        family: "7",
        operation: "GetStatus",
        realm: "default",
        resource: "primary",
      }),
    );
    expect(mocks.apiv1.searchRpcCalls).toHaveBeenCalledWith(
      paramsQuery(
        { family: "7" },
        {
          area: "ops",
          correlation_id: undefined,
          limit: 25,
          operation: "GetStatus",
          q: undefined,
          realm: "default",
          resource: "primary",
        },
      ),
    );
  });
  it("keeps realm inventory in the family captured before navigation", async () => {
    const { resourceService } = await import("@/features/resource/resource-service");
    const realms = {
      ok: true,
      status: 200,
      data: { entries: [{ resource: "default" }], next_after: null },
    };
    mocks.apiv1.listKvInventory.mockImplementationOnce(() => {
      window.history.pushState({}, "", "/admin/8/kv");
      return Promise.resolve(realms);
    });

    window.history.pushState({}, "", "/admin/7/kv");
    try {
      await resourceService.getResourceInventory("kv");
    } finally {
      window.history.pushState({}, "", "/");
    }

    expect(mocks.apiv1.listKvInventory).toHaveBeenCalledWith(
      expect.objectContaining({ params: { family: "7" } }),
    );
    expect(mocks.apiv1.listKvAreas).not.toHaveBeenCalled();
    expect(mocks.apiv1.listKvRealms).not.toHaveBeenCalled();
  });
});

describe("service endpoint contracts: Stream and search", () => {
  it("loads Stream rollups and resource records through scoped stream endpoints", async () => {
    const { streamService } = await import("@/features/stream/stream-service");

    window.history.pushState({}, "", "/admin/7/stream/default/ops/events");
    try {
      await streamService.getRealmRollup("default");
      await streamService.getAreaRollup("default", "ops");
      await streamService.getResourceDetail({
        area: "ops",
        realm: "default",
        resource: "events",
        routeFamily: 7,
      });
      await streamService.readResourceRecords({
        area: "ops",
        discriminator: "invoice",
        fromOffset: 4,
        limit: 25,
        realm: "default",
        resource: "events",
        routeFamily: 7,
      });
    } finally {
      window.history.pushState({}, "", "/");
    }

    expect(mocks.apiv1.listStreamAreas).toHaveBeenCalledWith(
      params({ family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.listStreamResources).toHaveBeenCalledWith(
      params({ area: "ops", family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.getStreamRealmWatermarks).toHaveBeenCalledWith(
      params({ family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.getStreamAreaWatermarks).toHaveBeenCalledWith(
      params({ area: "ops", family: "7", realm: "default" }),
    );
    expect(mocks.apiv1.getStreamResource).toHaveBeenCalledWith(
      params({ area: "ops", family: "7", realm: "default", resource: "events" }),
    );
    expect(mocks.apiv1.readStreamResourceRecords).toHaveBeenCalledWith(
      paramsQuery(
        { area: "ops", family: "7", realm: "default", resource: "events" },
        {
          discriminator: "invoice",
          from_offset: 4,
          limit: 25,
        },
      ),
    );
  });
  it("loads global admin search through the search endpoint with route-family scope", async () => {
    const { searchService } = await import("@/features/search/search-service");

    await expect(
      searchService.searchAdminState({
        area: "ops",
        domain: "queue",
        limit: 10,
        query: "settlement",
        realm: "default",
        resource: "settlement",
        routeFamily: "7",
      }),
    ).resolves.toMatchObject({
      results: [{ routeFamily: "7", title: "settlement" }],
      routeFamily: "7",
      total: 1,
    });

    expect(mocks.apiv1.searchAdminState).toHaveBeenCalledWith({
      query: {
        area: "ops",
        domain: "queue",
        limit: 10,
        operation: undefined,
        q: "settlement",
        realm: "default",
        resource: "settlement",
        route_family: "7",
      },
    });
  });
});
