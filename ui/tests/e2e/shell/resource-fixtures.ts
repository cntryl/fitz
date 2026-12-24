import type { DiagnosticSnapshot } from "@/adapters";
import type { DeepReadonly } from "../../readonly";
import { scenarioNow, scenarioTime } from "./api-fixtures";

export type ResourceScope = Readonly<{
  area: string;
  realm: string;
  resource: string;
  routeFamily?: number;
}>;

export type ResourceDomain = "kv" | "lease" | "notice" | "rpc" | "schedule" | "stream";

export function parseResourceScope(segments: readonly string[]): ResourceScope | null {
  if (segments.length < 9) {
    return null;
  }

  if (segments[3] !== "realms" || segments[5] !== "areas" || segments[7] !== "resources") {
    return null;
  }

  return {
    area: decodeURIComponent(segments[6] ?? ""),
    realm: decodeURIComponent(segments[4] ?? ""),
    resource: decodeURIComponent(segments[8] ?? ""),
  };
}

export function parseRouteResourceScope(path: string): ResourceScope {
  let parts = path.split("?")[0].split("/").filter(Boolean);
  let routeFamily: number | undefined;
  if (parts[0] === "admin") {
    routeFamily = Number(parts[1]) || undefined;
    parts = parts.slice(2);
  } else {
    routeFamily = Number(parts[0]) || undefined;
  }

  return {
    routeFamily,
    area: decodeURIComponent(parts[2] ?? ""),
    realm: decodeURIComponent(parts[1] ?? ""),
    resource: decodeURIComponent(parts[3] ?? ""),
  };
}

export function leaseSearchRowsFixture(
  scope: ResourceScope,
  expiresOffsetSeconds = 120,
  now = scenarioNow,
) {
  return {
    area: scope.area,
    items: [
      {
        acquired_at: scenarioTime(-45_000),
        area: scope.area,
        expires_at: new Date(now + expiresOffsetSeconds * 1000).toISOString(),
        owner_id: "owner-lease-primary",
        owner_session_id: "session-lease-primary",
        pending_waiters: 2,
        queued_token: 8,
        realm: scope.realm,
        resource: scope.resource,
        renewals: 0,
        route_family: scope.routeFamily ?? 1,
        state: "owned",
      },
    ],
    limit: 50,
    realm: scope.realm,
    resource: scope.resource,
    route_family: scope.routeFamily ?? 1,
  };
}

export function resourceDetailFixture(
  domain: ResourceDomain,
  scope: ResourceScope,
  diagnostics: DeepReadonly<DiagnosticSnapshot>,
) {
  if (domain === "kv") {
    return {
      area: scope.area,
      diagnostics,
      realm: scope.realm,
      resource: scope.resource,
      transactions_active: 18,
      estimated_record_count: 1280,
      estimated_storage_bytes: 0,
      estimate_complete: false,
      read_latency_avg_ms: 0,
      read_latency_p95_ms: 0,
      write_latency_avg_ms: 0,
      write_latency_p95_ms: 0,
    };
  }

  if (domain === "lease") {
    return {
      active_leases: 4,
      area: scope.area,
      diagnostics,
      oldest_lease_age_seconds: 47,
      realm: scope.realm,
      resource: scope.resource,
    };
  }

  if (domain === "notice") {
    return {
      area: scope.area,
      diagnostics,
      realm: scope.realm,
      resource: scope.resource,
      subscriptions_active: 9,
    };
  }

  if (domain === "rpc") {
    return {
      area: scope.area,
      diagnostics,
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
      realm: scope.realm,
      resource: scope.resource,
      workers_registered: 2,
      requests_pending: 1,
    };
  }

  if (domain === "schedule") {
    return {
      area: scope.area,
      cron: "*/5 * * * *",
      diagnostics,
      enabled: true,
      executions_total: 42,
      next_run: scenarioTime(60_000),
      realm: scope.realm,
      resource: scope.resource,
    };
  }

  return {
    area: scope.area,
    diagnostics,
    offset: 1200,
    realm: scope.realm,
    resource: scope.resource,
    sessions_active: 3,
    size_bytes: 4096,
    subscriptions_active: 0,
    watermark: 1210,
  };
}

export function resourceTimelineFixture(
  domain: string,
  scope: ResourceScope,
  diagnostics: DeepReadonly<DiagnosticSnapshot>,
) {
  return {
    area: scope.area,
    derived: false,
    diagnostics,
    domain,
    events: [
      {
        age_seconds: 5,
        area: scope.area,
        attempts: 2,
        correlation_id: "corr-1",
        domain,
        kind: "observation",
        message_id: 100,
        observed_at: scenarioTime(-5_000),
        operation: "GetStatus",
        owner_session: "session-1",
        realm: scope.realm,
        resource: scope.resource,
        summary: "Sample route transition observed.",
        worker_session: "worker-1",
      },
    ],
    family: null,
    limit: 12,
    realm: scope.realm,
    resource: scope.resource,
  };
}

export function scheduleExecutionObservationsFixture(scope: ResourceScope) {
  return {
    area: scope.area,
    has_more: false,
    limit: 20,
    offset: 0,
    observations: [
      {
        area: scope.area,
        cron: "*/5 * * * *",
        delivery_mode: "broadcast",
        executions_total: 42,
        last_run: scenarioTime(-5 * 60_000),
        next_run: scenarioTime(60_000),
        operation: "handoff",
        pending_handoffs: 1,
        realm: scope.realm,
        resource: scope.resource,
        route_family: scope.routeFamily ?? 1,
        status: "observed",
      },
      {
        area: scope.area,
        cron: "0 * * * *",
        delivery_mode: "single",
        executions_total: 3,
        last_run: null,
        next_run: scenarioTime(60 * 60_000),
        operation: "cleanup",
        pending_handoffs: 0,
        realm: scope.realm,
        resource: scope.resource,
        route_family: scope.routeFamily ?? 1,
        status: "scheduled",
      },
    ],
    realm: scope.realm,
    resource: scope.resource,
    route_family: scope.routeFamily ?? 1,
  };
}

export function scheduleMissedHandoffsFixture(scope: ResourceScope) {
  return {
    limit: 20,
    observations: [
      {
        age_seconds: 90,
        area: scope.area,
        claimed_at: scenarioTime(-30_000),
        delivery_mode: "broadcast",
        fire_at: scenarioTime(-90_000),
        fire_ms: scenarioNow - 90_000,
        operation: "handoff",
        realm: scope.realm,
        resource: scope.resource,
        route_family: scope.routeFamily ?? 1,
        status: "pending",
      },
    ],
    route_family: scope.routeFamily ?? 1,
  };
}

export function rpcCallsFixture(
  options: Readonly<{
    area: string;
    limit: number;
    operation?: string | null;
    realm: string;
    resource: string;
    routeFamily?: number;
  }>,
) {
  const operation = options.operation ?? "GetStatus";

  return {
    limit: options.limit,
    observations: [
      {
        area: options.area,
        average_latency_ms: 12,
        correlation_id: "corr-rpc-1",
        operation,
        realm: options.realm,
        age_seconds: 12,
        route: `rpc://${options.realm}/${options.area}/${options.resource}/${operation}`,
        submitted_at: scenarioTime(-12_000),
        requests_handled: 7,
        resource: options.resource,
        route_family: options.routeFamily ?? 1,
        state: "worker_registered",
        registered_at: scenarioTime(-60_000),
        worker_session_id: "worker-1",
      },
      {
        area: options.area,
        average_latency_ms: null,
        correlation_id: "corr-rpc-2",
        operation,
        realm: options.realm,
        age_seconds: 2,
        route: `rpc://${options.realm}/${options.area}/${options.resource}/${operation}`,
        submitted_at: scenarioTime(-2_000),
        requests_handled: null,
        resource: options.resource,
        route_family: options.routeFamily ?? 1,
        state: "pending",
        registered_at: null,
        worker_session_id: null,
      },
    ],
    route_family: options.routeFamily ?? 1,
  };
}

export function streamRecordsFixture(
  options: Readonly<{
    area: string;
    limit: number;
    realm: string;
    resource: string;
    routeFamily?: number;
  }>,
) {
  return {
    area: options.area,
    has_more: false,
    limit: options.limit,
    records: [
      {
        area: options.area,
        body: { base64: "eyJvayI6dHJ1ZX0=", len_bytes: 11, utf8: '{"ok":true}' },
        created_at_ms: scenarioNow - 1_000,
        discriminator: null,
        metadata: null,
        realm: options.realm,
        realm_offset: 0,
        resource: options.resource,
        resource_offset: 0,
        route_family: options.routeFamily ?? 1,
      },
    ],
    realm: options.realm,
    resource: options.resource,
    route_family: options.routeFamily ?? 1,
    from_offset: 0,
  };
}
