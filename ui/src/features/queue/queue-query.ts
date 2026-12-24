import type { InventoryScope } from "@/features/resource/resource-service";
import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { queueService } from "./queue-service";
import {
  currentRouteFamilySegment,
  DEFAULT_ROUTE_FAMILY_SEGMENT,
} from "@/shared/navigation/domains";
import type {
  DeadLetterFilters,
  DeadLetterList,
  QueueAreaDetail,
  QueueInventory,
  QueueOverview,
  QueueRealmDetail,
  QueueResourceRef,
} from "./queue-models";

export type { DeadLetterFilters, DeadLetterMessage, QueueResourceRef } from "./queue-models";

const queueQueries = queryScope("queue");

export const QUEUE_OVERVIEW_KEY = queueQueries.key("overview");
export const QUEUE_INVENTORY_KEY = queueQueries.key("inventory");

export function queueOverviewQueryKey(family = currentRouteFamilySegment()) {
  return queueQueries.key("overview", family);
}

export function queueInventoryQueryKey(family = currentRouteFamilySegment()) {
  return queueQueries.key("inventory", family);
}

export function queueRealmQueryKey(realm: string, family = currentRouteFamilySegment()) {
  return queueQueries.key("realm", family, realm);
}

export function queueAreaQueryKey(
  realm: string,
  area: string,
  family = currentRouteFamilySegment(),
) {
  return queueQueries.key("area", family, realm, area);
}

export function queueDeadLettersQueryKey(
  resourceRef: QueueResourceRef,
  filters: DeadLetterFilters = {},
  family = currentRouteFamilySegment(),
) {
  return queueQueries.key(
    "dead-letters",
    family,
    resourceRef.realm,
    resourceRef.area,
    resourceRef.resource,
    filters.family ?? DEFAULT_ROUTE_FAMILY_SEGMENT,
  );
}

export function queueDeadLettersQueryPrefix(
  resourceRef: QueueResourceRef,
  family = currentRouteFamilySegment(),
) {
  return queueQueries.prefix(
    "dead-letters",
    family,
    resourceRef.realm,
    resourceRef.area,
    resourceRef.resource,
  );
}

const queueOverviewQuery = defineQuery<{ family: string }, QueueOverview>({
  key: ({ family }) => queueOverviewQueryKey(family),
  fetch: ({ family }, { signal }) => queueService.getOverview({ routeFamily: family, signal }),
});

const queueInventoryQuery = defineQuery<{ family: string } & InventoryScope, QueueInventory>({
  key: ({ family, realm, area, after }) =>
    queueQueries.key("inventory", family, realm ?? "", area ?? "", after ?? ""),
  fetch: ({ family, realm, area, after }, { signal }) =>
    queueService.listInventory({ routeFamily: family, realm, area, after, signal }),
});

const queueRealmQuery = defineQuery<{ family: string; realm: string }, QueueRealmDetail>({
  key: ({ family, realm }) => queueRealmQueryKey(realm, family),
  fetch: ({ family, realm }, { signal }) =>
    queueService.getRealm(realm, { routeFamily: family, signal }),
});

const queueAreaQuery = defineQuery<
  { area: string; family: string; realm: string },
  QueueAreaDetail
>({
  key: ({ area, family, realm }) => queueAreaQueryKey(realm, area, family),
  fetch: ({ area, family, realm }, { signal }) =>
    queueService.getArea(realm, area, { routeFamily: family, signal }),
});

interface QueueDeadLettersQueryInput {
  readonly family: string;
  readonly filters: DeadLetterFilters;
  readonly resourceRef: QueueResourceRef;
}

const queueDeadLettersQuery = defineQuery<QueueDeadLettersQueryInput, DeadLetterList>({
  key: ({ family, filters, resourceRef }) => queueDeadLettersQueryKey(resourceRef, filters, family),
  fetch: ({ family, filters, resourceRef }, { signal }) =>
    queueService.listDeadLetters(resourceRef, filters, { routeFamily: family, signal }),
});

export function createQueueOverviewQuery() {
  return createQuery(queueOverviewQuery, { family: currentRouteFamilySegment() });
}

export function createQueueInventoryQuery(scope: InventoryScope = {}) {
  return createQuery(queueInventoryQuery, {
    family: currentRouteFamilySegment(),
    ...scope,
  });
}

export function createQueueRealmQuery(realm: string) {
  return createQuery(queueRealmQuery, { family: currentRouteFamilySegment(), realm });
}

export function createQueueAreaQuery(realm: string, area: string) {
  return createQuery(queueAreaQuery, { area, family: currentRouteFamilySegment(), realm });
}

export function createQueueDeadLettersQuery(
  resourceRef: QueueResourceRef,
  filters: DeadLetterFilters = {},
) {
  return createQuery(queueDeadLettersQuery, {
    family: currentRouteFamilySegment(),
    filters,
    resourceRef,
  });
}
