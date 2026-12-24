import {
  activeSessionDto,
  activeSessionModel,
  activeSessionsOverviewDto,
  activeSessionsOverviewModel,
  systemDto,
  systemModel,
} from "./fixtures/system-dtos";
import {
  queueStatsDto,
  queueStatsModel,
  queueResourceDetailDto,
  queueResourceDetailModel,
  queueResourceTimelineDto,
  queueResourceTimelineModel,
  queueResourceComparisonDto,
  queueResourceComparisonModel,
  queueInflightDto,
  queueInflightModel,
  kvStatsDto,
  kvStatsModel,
  leaseStatsDto,
  leaseStatsModel,
  noticeStatsDto,
  noticeStatsModel,
  rpcStatsDto,
  rpcStatsModel,
  scheduleStatsDto,
  scheduleStatsModel,
  streamStatsDto,
  streamStatsModel,
} from "./fixtures/domain-stats-dtos";
import { describe, expect, it } from "vite-plus/test";
import { mapQueueDeadLetter, mapQueueStats } from "@/features/queue/queue-mappers";
import {
  mapQueueInflight,
  mapQueueResourceComparison,
  mapQueueResourceDetail,
  mapQueueResourceTimeline,
} from "@/features/queue/queue-resource-mappers";
import { mapKvStats } from "@/features/kv/kv-mappers";
import { mapLeaseStats } from "@/features/lease/lease-mappers";
import {
  mapNoticeDeliveryRows,
  mapNoticeResourceOperationRows,
  mapNoticeStats,
} from "@/features/notice/notice-mappers";
import { mapRpcStats } from "@/features/rpc/rpc-mappers";
import { mapScheduleStats } from "@/features/schedule/schedule-mappers";
import { mapStreamStats } from "@/features/stream/stream-mappers";
import { mapActiveSession, mapActiveSessionsOverview } from "@/features/session/session-mappers";
import { mapSystemOverview } from "@/features/system/system-mappers";

describe("Data query layer", () => {
  it("keeps one route publish rate when Notice repeats it per subscription", () => {
    const mapped = mapNoticeResourceOperationRows(
      {
        limit: 50,
        observations: [
          {
            area: "ops",
            notifications_received: 8,
            publishes_per_minute: 12.5,
            publishes_total: 100,
            realm: "default",
            resource: "orders",
            route: "notice://default/ops/orders/RefreshProjection",
            route_family: 1,
            session_id: "session-1",
            status: "active_subscription",
            subscription_id: 11,
          },
          {
            area: "ops",
            notifications_received: 5,
            publishes_per_minute: 12.5,
            publishes_total: 100,
            realm: "default",
            resource: "orders",
            route: "notice://default/ops/orders/RefreshProjection",
            route_family: 1,
            session_id: "session-2",
            status: "active_subscription",
            subscription_id: 12,
          },
          {
            area: "ops",
            notifications_received: 1,
            publishes_per_minute: 90,
            publishes_total: 4,
            realm: "other",
            resource: "orders",
            route: "notice://other/ops/orders/RefreshProjection",
            route_family: 1,
            session_id: "out-of-scope",
            status: "active_subscription",
            subscription_id: 13,
          },
          {
            area: "ops",
            notifications_received: 1,
            publishes_per_minute: 40,
            publishes_total: 4,
            realm: "default",
            resource: "orders",
            route: "notice://default/ops/orders/RefreshProjection/archive",
            route_family: 1,
            session_id: "sibling-route",
            status: "active_subscription",
            subscription_id: 14,
          },
        ],
        route_family: 1,
      },
      { area: "ops", realm: "default", resource: "orders" },
    );

    expect(mapped.operations).toEqual([
      {
        activeSubscribers: 2,
        latencyMs: null,
        operation: "RefreshProjection",
        route: "notice://default/ops/orders/RefreshProjection",
        rollingMessageCount: 12.5,
      },
      {
        activeSubscribers: 1,
        latencyMs: null,
        operation: "RefreshProjection/archive",
        rollingMessageCount: 40,
        route: "notice://default/ops/orders/RefreshProjection/archive",
      },
    ]);
    expect(mapped.observationsReturned).toBe(4);
  });
});

describe("Data query layer: DTO mappers", () => {
  it("filters Notice delivery evidence to one exact operation route", () => {
    const mapped = mapNoticeDeliveryRows(
      {
        limit: 50,
        observations: [
          {
            area: "ops",
            notifications_received: 1,
            publishes_per_minute: 2,
            publishes_total: 3,
            realm: "default",
            resource: "orders",
            route: "notice://default/ops/orders/RefreshProjection",
            route_family: 1,
            session_id: "match",
            status: "active_subscription",
            subscription_id: 1,
          },
          {
            area: "ops",
            notifications_received: 1,
            publishes_per_minute: 2,
            publishes_total: 3,
            realm: "default",
            resource: "orders",
            route: "notice://default/ops/orders/RefreshProjection/archive",
            route_family: 1,
            session_id: "prefix-match-only",
            status: "active_subscription",
            subscription_id: 2,
          },
        ],
        route_family: 1,
      },
      { area: "ops", operation: "RefreshProjection", realm: "default", resource: "orders" },
    );

    expect(mapped.observations.map((row) => row.sessionId)).toEqual(["match"]);
  });

  it("maps queue DTOs to camelCase app models", () => {
    expect(
      mapQueueDeadLetter({
        realm: "r",
        area: "a",
        resource: "q",
        family: 4,
        message_id: 42,
        attempts: 3,
        reason: "exhausted retries",
        dead_lettered_at: "2026-05-04T12:00:00Z",
      }),
    ).toEqual({
      realm: "r",
      area: "a",
      resource: "q",
      family: 4,
      messageId: 42,
      attempts: 3,
      reason: "exhausted retries",
      deadLetteredAt: "2026-05-04T12:00:00Z",
    });
  });
  it("maps domain stats DTOs to app models", () => {
    expect(mapQueueStats(queueStatsDto)).toEqual(queueStatsModel);
    expect(mapQueueResourceDetail(queueResourceDetailDto)).toEqual(queueResourceDetailModel);
    expect(mapQueueResourceTimeline(queueResourceTimelineDto)).toEqual(queueResourceTimelineModel);
    expect(mapQueueResourceComparison(queueResourceComparisonDto)).toEqual(
      queueResourceComparisonModel,
    );
    expect(mapQueueInflight(queueInflightDto)).toEqual(queueInflightModel);
    expect(mapKvStats(kvStatsDto)).toEqual(kvStatsModel);
    expect(mapLeaseStats(leaseStatsDto)).toEqual(leaseStatsModel);
    expect(mapNoticeStats(noticeStatsDto)).toEqual(noticeStatsModel);
    expect(mapRpcStats(rpcStatsDto)).toEqual(rpcStatsModel);
    expect(mapScheduleStats(scheduleStatsDto)).toEqual(scheduleStatsModel);
    expect(mapStreamStats(streamStatsDto)).toEqual(streamStatsModel);
  });
  it("maps sessions and system overview DTOs", () => {
    expect(mapActiveSession(activeSessionDto)).toEqual(activeSessionModel);
    expect(mapActiveSessionsOverview(activeSessionsOverviewDto)).toEqual(
      activeSessionsOverviewModel,
    );
    const systemOverview = mapSystemOverview(systemDto, "line-a\nline-b");

    expect(Date.parse(systemOverview.fetchedAt)).not.toBeNaN();
    expect(systemOverview).toEqual(systemModel(systemOverview.fetchedAt));
  });
});
