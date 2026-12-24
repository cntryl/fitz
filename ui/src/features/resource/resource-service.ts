import { apiParamsQuery, apiv1 } from "@/adapters";
import { unwrapResponse, type ServiceRequestOptions } from "@/shared/errors/api";
import {
  routeFamilyRequest,
  type RouteFamilyRequestOptions,
} from "@/shared/navigation/route-family-request";
import {
  getResourceInventoryAdapter,
  type InventoryResourceEntry,
} from "./resource-domain-adapters";
import type { DomainId, ResourceInventory, ResourceInventoryResource } from "./resource-models";
import { loadNamePage } from "./name-page";
import { hasText } from "@/shared/present";
import type { Mutable } from "@/shared/types";

export type InventoryScope = {
  readonly realm?: string;
  readonly area?: string;
  readonly after?: string;
};

export function mapInventoryResource(
  entry: Readonly<InventoryResourceEntry>,
): ResourceInventoryResource {
  const resource: Mutable<ResourceInventoryResource> = {
    resource: entry.resource,
  };

  if (entry.estimate_complete !== undefined) resource.estimateComplete = entry.estimate_complete;
  if (entry.estimated_record_count !== undefined) {
    resource.estimatedRecordCount = entry.estimated_record_count;
  }
  if (entry.estimated_storage_bytes !== undefined) {
    resource.estimatedStorageBytes = entry.estimated_storage_bytes;
  }
  if (entry.operation !== undefined) resource.operation = entry.operation;
  if (entry.read_latency_avg_ms !== undefined) {
    resource.readLatencyAvgMs = entry.read_latency_avg_ms;
  }
  if (entry.read_latency_p95_ms !== undefined) {
    resource.readLatencyP95Ms = entry.read_latency_p95_ms;
  }
  if (entry.transactions_active !== undefined) {
    resource.transactionsActive = entry.transactions_active;
  }
  if (entry.write_latency_avg_ms !== undefined) {
    resource.writeLatencyAvgMs = entry.write_latency_avg_ms;
  }
  if (entry.write_latency_p95_ms !== undefined) {
    resource.writeLatencyP95Ms = entry.write_latency_p95_ms;
  }
  if ("active_leases" in entry) resource.activeLeases = entry.active_leases;
  if ("committed_event_count" in entry) {
    resource.committedEventCount = entry.committed_event_count;
  }
  if ("next_run" in entry) resource.nextRun = entry.next_run;
  if ("notifications_received" in entry) {
    resource.notificationsReceived = entry.notifications_received;
  }
  if ("oldest_lease_age_seconds" in entry) {
    resource.oldestLeaseAgeSeconds = entry.oldest_lease_age_seconds;
  }
  if ("pending_claims" in entry) resource.pendingClaims = entry.pending_claims;
  if ("publishes_per_minute" in entry) {
    resource.publishesPerMinute = entry.publishes_per_minute;
  }
  if ("requests_pending" in entry) resource.requestsPending = entry.requests_pending;
  if ("schedules_active" in entry) resource.schedulesActive = entry.schedules_active;
  if ("sessions_active" in entry) resource.sessionsActive = entry.sessions_active;
  if ("size_bytes" in entry) resource.sizeBytes = entry.size_bytes;
  if ("slowest_worker_average_latency_ms" in entry) {
    resource.slowestWorkerAverageLatencyMs = entry.slowest_worker_average_latency_ms;
  }
  if ("subscriptions_active" in entry) {
    resource.subscriptionsActive = entry.subscriptions_active;
  }
  if ("waiters" in entry) resource.waiters = entry.waiters;
  if ("workers_registered" in entry) resource.workersRegistered = entry.workers_registered;

  return resource;
}

async function getKvInventory(
  { realm, area, after }: InventoryScope,
  family: string,
  requestOptions: ServiceRequestOptions,
): Promise<ResourceInventory> {
  const domain = "kv";
  const page = unwrapResponse(
    await apiv1.listKvInventory(apiParamsQuery({ family }, { realm, area, after }, requestOptions)),
    "Unable to load KV inventory",
  );
  const nextAfter = page.next_after ?? undefined;
  if (!hasText(realm)) {
    return {
      domain,
      nextAfter,
      realms: page.entries.map((entry) => ({ realm: entry.resource, areas: [] })),
    };
  }
  if (!hasText(area)) {
    return {
      domain,
      nextAfter,
      realms: [
        {
          realm,
          areas: page.entries.map((entry) => ({
            area: entry.resource,
            resources: [],
            resourceEntries: [],
          })),
        },
      ],
    };
  }
  const resourceEntries = page.entries.map(mapInventoryResource);
  return {
    domain,
    nextAfter,
    realms: [
      {
        realm,
        areas: [
          { area, resourceEntries, resources: resourceEntries.map((entry) => entry.resource) },
        ],
      },
    ],
  };
}

export async function getResourceInventory(
  domain: DomainId,
  options: RouteFamilyRequestOptions & InventoryScope = {},
): Promise<ResourceInventory> {
  const { realm, area, after, ...request } = options;
  const { family, requestOptions } = routeFamilyRequest(request);
  if (domain === "kv") return getKvInventory({ realm, area, after }, family, requestOptions);
  const adapter = getResourceInventoryAdapter(domain);
  if (!hasText(realm)) {
    const page = await loadNamePage(after, (cursor) =>
      adapter.listRealms(family, requestOptions, cursor),
    );
    return {
      domain,
      nextAfter: page.nextAfter,
      refusedCursor: page.refusedCursor,
      unanswered: page.unanswered,
      realms: page.entries.map((entry) => ({ realm: entry.realm, areas: [] })),
    };
  }
  if (!hasText(area)) {
    const page = await loadNamePage(after, (cursor) =>
      adapter.listAreas(realm, family, requestOptions, cursor),
    );
    return {
      domain,
      nextAfter: page.nextAfter,
      refusedCursor: page.refusedCursor,
      unanswered: page.unanswered,
      realms: [
        {
          realm,
          areas: page.entries.map((entry) => ({
            area: entry.area,
            resources: [],
            resourceEntries: [],
          })),
        },
      ],
    };
  }
  const page = await loadNamePage(after, (cursor) =>
    adapter.listResources({ area, realm }, family, requestOptions, cursor),
  );
  const resourceEntries = page.entries.map((dto) => mapInventoryResource(dto));
  return {
    domain,
    nextAfter: page.nextAfter,
    refusedCursor: page.refusedCursor,
    unanswered: page.unanswered,
    realms: [
      {
        realm,
        areas: [
          { area, resourceEntries, resources: resourceEntries.map((entry) => entry.resource) },
        ],
      },
    ],
  };
}

export const resourceService = {
  getResourceInventory,
};
