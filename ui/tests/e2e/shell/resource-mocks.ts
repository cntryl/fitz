import type { DiagnosticSnapshot } from "@/adapters";
import type { DeepReadonly, ReadonlyPage } from "../../readonly";
import {
  adminFeatures,
  domainAreasByRealm,
  domainOverviewData,
  domainResourcesByArea,
  makeDiagnosticSnapshot,
  mockAdminFeatures,
  numberOr,
  present,
  serveAdminApi,
  scenarioTime,
  topologyApiPayload,
} from "./api-fixtures";
import {
  type ResourceDomain,
  type ResourceScope,
  leaseSearchRowsFixture,
  parseResourceScope,
  resourceDetailFixture,
  resourceTimelineFixture,
  rpcCallsFixture,
  scheduleExecutionObservationsFixture,
  scheduleMissedHandoffsFixture,
  streamRecordsFixture,
} from "./resource-fixtures";

export async function mockResourceDetailApis(
  page: ReadonlyPage,
  domain: ResourceDomain,
  routeScope: Readonly<ResourceScope>,
  options: Readonly<{ now?: number }> = {},
) {
  const diagnostics = makeDiagnosticSnapshot();

  await mockAdminFeatures(page);

  await serveAdminApi(page, (segments, url) => {
    if (segments.length === 3 && segments[2] === "topology") {
      return topologyApiPayload;
    }

    if (segments[2] === "features") {
      return adminFeatures;
    }

    if (segments.length < 3 || segments[2] !== domain) {
      return null;
    }

    return (
      collectionAnswer(domain, routeScope, segments) ??
      liveAnswer(domain, routeScope, segments, url, options.now) ??
      resourceAnswer(domain, routeScope, segments, url, diagnostics)
    );
  });
}

export async function mockScheduleResourceApis(
  page: ReadonlyPage,
  routeScope: Readonly<ResourceScope>,
) {
  const diagnostics = makeDiagnosticSnapshot();

  await mockAdminFeatures(page);

  await serveAdminApi(page, (segments, url) => {
    if (segments.length === 3 && segments[2] === "topology") {
      return topologyApiPayload;
    }

    if (segments[2] === "features") {
      return adminFeatures;
    }

    if (segments.length < 3 || segments[2] !== "schedule") {
      return null;
    }

    return (
      scheduleCollectionAnswer(routeScope, segments, url) ??
      scheduleResourceAnswer(routeScope, segments, url, diagnostics)
    );
  });
}

export function queueTimelineFixture(scope: Readonly<ResourceScope>) {
  return {
    area: scope.area,
    derived: false,
    diagnostics: makeDiagnosticSnapshot(),
    domain: "queue",
    events: [
      {
        age_seconds: 2,
        area: scope.area,
        attempts: 1,
        correlation_id: "corr-queue",
        domain: "queue",
        kind: "transition",
        message_id: 200,
        observed_at: scenarioTime(-2_000),
        operation: "Peek",
        owner_session: "session-queue-1",
        realm: scope.realm,
        resource: scope.resource,
        summary: "Queue worker activity sample.",
        worker_session: "worker-queue-1",
      },
    ],
    family: scope.routeFamily ?? 1,
    limit: 8,
    realm: scope.realm,
    resource: scope.resource,
  };
}

export async function mockQueueResourceApis(
  page: ReadonlyPage,
  routeScope: Readonly<ResourceScope>,
) {
  const diagnostics = makeDiagnosticSnapshot();

  await mockAdminFeatures(page);

  await serveAdminApi(page, (segments) => {
    if (segments.length === 3 && segments[2] === "topology") {
      return topologyApiPayload;
    }

    if (segments[2] === "features") {
      return adminFeatures;
    }

    if (segments.length < 9 || segments[2] !== "queue") {
      return null;
    }

    const apiScope = parseResourceScope(segments);
    const scope = apiScope ? { ...apiScope, routeFamily: routeScope.routeFamily } : null;

    if (!scope) {
      return null;
    }

    if (
      scope.area !== routeScope.area ||
      scope.realm !== routeScope.realm ||
      scope.resource !== routeScope.resource
    ) {
      return null;
    }

    return segments.length === 9
      ? queueDetail(scope, diagnostics)
      : queueViewAnswer(routeScope, scope, segments);
  });
}

function collectionAnswer(
  domain: ResourceDomain,
  routeScope: Readonly<ResourceScope>,
  segments: readonly string[],
) {
  const baseFixture = domainOverviewData[domain as keyof typeof domainOverviewData];
  if (segments.length === 4 && segments[3] === "stats") {
    return baseFixture.stats;
  }

  if (segments.length === 4 && segments[3] === "realms") {
    return { realms: baseFixture.realms };
  }

  if (segments.length === 6 && segments[3] === "realms" && segments[5] === "areas") {
    const realm = decodeURIComponent(segments[4] ?? routeScope.realm);
    return {
      areas: domainAreasByRealm(domain, realm).map((area) => ({ area })),
      realm,
    };
  }

  if (segments.length === 8 && segments[3] === "realms" && segments[5] === "areas") {
    const realm = decodeURIComponent(segments[4] ?? routeScope.realm);
    const area = decodeURIComponent(segments[6] ?? routeScope.area);
    return {
      area,
      realm,
      resources: domainResourcesByArea(domain, realm, area),
    };
  }

  if (
    domain === "stream" &&
    segments.length === 8 &&
    segments[3] === "realms" &&
    segments[5] === "areas" &&
    segments[7] === "watermarks"
  ) {
    const realm = decodeURIComponent(segments[4] ?? "");
    const area = decodeURIComponent(segments[6] ?? "");

    if (realm === routeScope.realm && area === routeScope.area) {
      return {
        area,
        family_watermarks: [{ family: routeScope.routeFamily ?? 1, watermark: 20 }],
        realm,
        resource_count: 2,
      };
    }
  }

  return null;
}

function liveAnswer(
  domain: ResourceDomain,
  routeScope: Readonly<ResourceScope>,
  segments: readonly string[],
  url: Readonly<URL>,
  now?: number,
) {
  if (domain === "rpc" && segments.length === 4 && segments[3] === "pending") {
    return {
      requests: [
        {
          age_seconds: 7,
          correlation_id: "corr-1",
          route: "GetStatus",
          submitted_at: scenarioTime(-7_000),
          worker_session_id: "worker-1",
        },
      ],
    };
  }

  if (domain === "rpc" && segments.length === 4 && segments[3] === "calls") {
    return rpcCallsFixture({
      area: url.searchParams.get("area") ?? routeScope.area,
      limit: numberOr(url.searchParams.get("limit"), 200),
      operation: url.searchParams.get("operation"),
      realm: url.searchParams.get("realm") ?? routeScope.realm,
      routeFamily: routeScope.routeFamily,
      resource: url.searchParams.get("resource") ?? routeScope.resource,
    });
  }

  if (domain === "lease" && segments.length === 4 && segments[3] === "search") {
    return leaseSearchRowsFixture(routeScope, 120, now);
  }

  return null;
}

function resourceAnswer(
  domain: ResourceDomain,
  routeScope: Readonly<ResourceScope>,
  segments: readonly string[],
  url: Readonly<URL>,
  diagnostics: DeepReadonly<DiagnosticSnapshot>,
) {
  const apiScope = parseResourceScope(segments);
  const scope = apiScope ? { ...apiScope, routeFamily: routeScope.routeFamily } : null;

  if (!scope) {
    return null;
  }

  if (
    scope.area !== routeScope.area ||
    scope.realm !== routeScope.realm ||
    scope.resource !== routeScope.resource
  ) {
    return null;
  }

  return (
    evidenceAnswer(domain, scope, segments, url, diagnostics) ??
    stateAnswer(domain, routeScope, scope, segments, url) ??
    rpcAnswer(domain, scope, segments, diagnostics)
  );
}

function evidenceAnswer(
  domain: ResourceDomain,
  scope: Readonly<ResourceScope>,
  segments: readonly string[],
  url: Readonly<URL>,
  diagnostics: DeepReadonly<DiagnosticSnapshot>,
) {
  if (segments.length === 9) {
    return resourceDetailFixture(domain, scope, diagnostics);
  }

  if (segments.length === 10 && segments[9] === "events") {
    return resourceTimelineFixture(domain, scope, diagnostics);
  }

  if (segments.length === 10 && segments[9] === "records" && domain === "stream") {
    return streamRecordsFixture({
      area: scope.area,
      limit: numberOr(url.searchParams.get("limit"), 50),
      realm: scope.realm,
      routeFamily: scope.routeFamily,
      resource: scope.resource,
    });
  }

  if (segments.length === 10 && segments[9] === "transactions" && domain === "kv") {
    return {
      transactions: [
        {
          area: scope.area,
          idle_seconds: 11,
          mode: "write",
          operations_count: 4,
          realm: scope.realm,
          resource: scope.resource,
          started_at: scenarioTime(-11_000),
          tx_id: 101,
        },
      ],
    };
  }

  return null;
}

function stateAnswer(
  domain: ResourceDomain,
  routeScope: Readonly<ResourceScope>,
  scope: Readonly<ResourceScope>,
  segments: readonly string[],
  url: Readonly<URL>,
) {
  if (segments.length === 10 && segments[9] === "rows" && domain === "kv") {
    return {
      area: scope.area,
      has_more: false,
      items: [
        {
          key: { base64: "dXNlcjox", len_bytes: 6, utf8: "user:1" },
          value: { base64: "YWxpY2U=", len_bytes: 5, utf8: "alice" },
        },
      ],
      limit: numberOr(url.searchParams.get("limit"), 50),
      next_cursor: null,
      realm: scope.realm,
      resource: scope.resource,
      route_family: scope.routeFamily ?? 1,
      starts_with: { base64: "", len_bytes: 0, utf8: "" },
    };
  }

  if (segments.length === 10 && segments[9] === "subscriptions" && domain === "notice") {
    return {
      subscriptions: [
        {
          created_at: scenarioTime(-10 * 60_000),
          notifications_received: 8,
          pattern: "notifications/**",
          realm: scope.realm,
          session_id: "session-1",
          subscription_id: 11,
        },
      ],
    };
  }

  return null;
}

function rpcAnswer(
  domain: ResourceDomain,
  scope: Readonly<ResourceScope>,
  segments: readonly string[],
  diagnostics: DeepReadonly<DiagnosticSnapshot>,
) {
  if (segments.length === 10 && segments[9] === "operations" && domain === "rpc") {
    return {
      operations: [
        {
          operation: "GetStatus",
          workers_registered: 2,
          requests_pending: 1,
          requests_handled_by_live_workers: 9,
          slowest_worker_average_latency_ms: 12,
        },
        {
          operation: "SetState",
          workers_registered: 0,
          requests_pending: 0,
          requests_handled_by_live_workers: 0,
          slowest_worker_average_latency_ms: null,
        },
      ],
      workers_registered: 2,
      requests_pending: 1,
    };
  }

  if (segments.length === 11 && domain === "rpc" && segments[9] === "operations") {
    return {
      area: scope.area,
      diagnostics,
      operation: decodeURIComponent(segments[10] ?? "GetStatus"),
      realm: scope.realm,
      requests_pending: 1,
      requests_handled_by_live_workers: 9,
      resource: scope.resource,
      slowest_worker_average_latency_ms: 12,
      worker_latency_buckets: {
        over_100ms: 0,
        under_100ms: 0,
        under_25ms: 1,
        under_5ms: 1,
      },
      workers_registered: 2,
    };
  }

  return null;
}

function scheduleCollectionAnswer(
  routeScope: Readonly<ResourceScope>,
  segments: readonly string[],
  url: Readonly<URL>,
) {
  if (segments.length === 4 && segments[3] === "stats") {
    return domainOverviewData.schedule.stats;
  }

  if (segments.length === 4 && segments[3] === "realms") {
    return { realms: domainOverviewData.schedule.realms };
  }

  if (segments.length === 4 && segments[3] === "missed") {
    return scheduleMissedHandoffsFixture({
      area: url.searchParams.get("area") ?? routeScope.area,
      realm: url.searchParams.get("realm") ?? routeScope.realm,
      routeFamily: routeScope.routeFamily,
      resource: url.searchParams.get("resource") ?? routeScope.resource,
    });
  }

  if (segments.length === 6 && segments[3] === "realms" && segments[5] === "areas") {
    const realm = decodeURIComponent(segments[4] ?? routeScope.realm);
    return {
      areas: domainAreasByRealm("schedule", realm).map((area) => ({ area })),
      realm,
    };
  }

  if (segments.length === 8 && segments[3] === "realms" && segments[5] === "areas") {
    const realm = decodeURIComponent(segments[4] ?? routeScope.realm);
    const area = decodeURIComponent(segments[6] ?? routeScope.area);
    return {
      area,
      realm,
      resources: domainResourcesByArea("schedule", realm, area),
    };
  }

  return null;
}

function scheduleResourceAnswer(
  routeScope: Readonly<ResourceScope>,
  segments: readonly string[],
  url: Readonly<URL>,
  diagnostics: DeepReadonly<DiagnosticSnapshot>,
) {
  const apiScope = parseResourceScope(segments);
  const scope = apiScope ? { ...apiScope, routeFamily: routeScope.routeFamily } : null;

  if (!scope) {
    return null;
  }

  if (
    scope.area !== routeScope.area ||
    scope.realm !== routeScope.realm ||
    scope.resource !== routeScope.resource
  ) {
    return null;
  }

  if (segments.length === 9) {
    return resourceDetailFixture("schedule", scope, diagnostics);
  }

  if (segments.length === 10 && segments[9] === "executions") {
    const fixture = scheduleExecutionObservationsFixture(scope);
    const operation = url.searchParams.get("operation");
    const offset = Number(url.searchParams.get("offset") ?? 0);
    const limit = Number(url.searchParams.get("limit") ?? fixture.limit);
    const observations = present(operation)
      ? fixture.observations.filter((row) => row.operation === operation)
      : fixture.observations;
    return {
      ...fixture,
      has_more: observations.length > offset + limit,
      limit,
      observations: observations.slice(offset, offset + limit),
      offset,
    };
  }

  return null;
}

function queueDetail(
  scope: Readonly<ResourceScope>,
  diagnostics: DeepReadonly<DiagnosticSnapshot>,
) {
  return {
    area: scope.area,
    backlog_age_buckets: {
      over_15m: 0,
      under_1m: 2,
      under_5m: 1,
      under_15m: 0,
    },
    complete_success_total: 12,
    delay_age_buckets: {
      over_15m: 0,
      under_1m: 0,
      under_5m: 0,
      under_15m: 0,
    },
    diagnostics,
    enqueue_success_total: 24,
    in_rate_per_second: 1.5,
    messages_dead_lettered: 0,
    messages_delayed: 1,
    messages_inflight: 2,
    messages_ready: 6,
    messages_total: 9,
    oldest_backlog_age_seconds: 28,
    oldest_message_age_seconds: 42,
    out_rate_per_second: 0.75,
    realm: scope.realm,
    resource: scope.resource,
    status: "falling_behind",
    subscriptions_active: 2,
  };
}

function queueViewAnswer(
  routeScope: Readonly<ResourceScope>,
  scope: Readonly<ResourceScope>,
  segments: readonly string[],
) {
  if (segments.length === 10 && segments[9] === "inflight") {
    return {
      inflight: [
        {
          area: scope.area,
          attempts: 1,
          expires_at: scenarioTime(5 * 60_000),
          family: routeScope.routeFamily ?? 1,
          inflight_token: "token-1",
          message_id: 101,
          realm: scope.realm,
          resource: scope.resource,
          session_id: "session-queue-1",
        },
      ],
    };
  }

  if (segments.length === 10 && segments[9] === "dead-letters") {
    return {
      messages: [
        {
          area: scope.area,
          attempts: 2,
          dead_lettered_at: scenarioTime(-60_000),
          family: routeScope.routeFamily ?? 1,
          message_id: 88,
          realm: scope.realm,
          reason: "Transient failure",
          resource: scope.resource,
          session_id: "session-queue-2",
        },
      ],
      truncated: false,
    };
  }

  if (segments.length === 10 && segments[9] === "events") {
    return queueTimelineFixture(scope);
  }

  return null;
}
