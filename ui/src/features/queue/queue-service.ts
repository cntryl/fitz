import type { InventoryScope } from "@/features/resource/resource-service";
import { apiParams, apiParamsQuery, apiv1 } from "@/adapters";
import { loadNamePage, namePageQuery } from "@/features/resource/name-page";
import {
  AppApiError,
  ensureResponseOk,
  unwrapResponse,
  type ServiceRequestOptions,
  type ServiceResponse,
} from "@/shared/errors/api";
import { apiRouteFamilySegment } from "@/shared/navigation/domains";
import {
  routeFamilyRequest,
  type RouteFamilyRequestOptions,
} from "@/shared/navigation/route-family-request";
import {
  mapQueueAreaDetail,
  mapQueueDeadLetter,
  mapQueueOverview,
  mapQueueRealmDetail,
  mapQueueResource,
} from "./queue-mappers";
import type {
  DeadLetterFilters,
  DeadLetterList,
  QueueAreaDetail,
  QueueInventory,
  QueueOverview,
  QueueRealmDetail,
  QueueResourceRef,
} from "./queue-models";
import { hasText, isPresent } from "@/shared/present";

export type { DeadLetterFilters, DeadLetterMessage, QueueResourceRef } from "./queue-models";

async function getOverview(options: RouteFamilyRequestOptions = {}): Promise<QueueOverview> {
  const { family, requestOptions } = routeFamilyRequest(options);
  const [realmsResponse, statsResponse] = await Promise.all([
    apiv1.listQueueRealms(apiParams({ family }, requestOptions)),
    apiv1.getQueueStats(apiParams({ family }, requestOptions)),
  ]);

  return mapQueueOverview(
    unwrapResponse(realmsResponse, "Unable to load queue realms").realms,
    unwrapResponse(statsResponse, "Unable to load queue statistics"),
  );
}

async function getRealm(
  realm: string,
  options: RouteFamilyRequestOptions = {},
): Promise<QueueRealmDetail> {
  const { family, requestOptions } = routeFamilyRequest(options);
  const response = await apiv1.getQueueRealm(apiParams({ family, realm }, requestOptions));

  return mapQueueRealmDetail(unwrapResponse(response, `Unable to load queue realm ${realm}`));
}

async function getArea(
  realm: string,
  area: string,
  options: RouteFamilyRequestOptions = {},
): Promise<QueueAreaDetail> {
  const { family, requestOptions } = routeFamilyRequest(options);
  const response = await apiv1.getQueueArea(apiParams({ area, family, realm }, requestOptions));

  return mapQueueAreaDetail(unwrapResponse(response, `Unable to load queue area ${realm}/${area}`));
}

async function listDeadLetters(
  resourceRef: QueueResourceRef,
  filters: DeadLetterFilters = {},
  options: RouteFamilyRequestOptions = {},
): Promise<DeadLetterList> {
  const { family, requestOptions } = routeFamilyRequest(options);
  const response = await apiv1.listQueueDeadLetters(
    apiParams(
      {
        area: resourceRef.area,
        family: isPresent(filters.family) ? apiRouteFamilySegment(filters.family) : family,
        realm: resourceRef.realm,
        resource: resourceRef.resource,
      },
      requestOptions,
    ),
  );

  const dto = unwrapResponse(response, "Unable to load queue dead-letter messages");
  return {
    messages: dto.messages.map(mapQueueDeadLetter),
    truncated: dto.truncated,
    unanswered: dto.unanswered,
  };
}

async function listInventory(
  options: RouteFamilyRequestOptions & InventoryScope = {},
): Promise<QueueInventory> {
  const { realm, area, after, ...request } = options;
  const { family, requestOptions } = routeFamilyRequest(request);
  if (!hasText(realm)) {
    const { realms, next_cursor, refusedCursor, unanswered } = await loadNamePage(
      after,
      async (cursor) =>
        unwrapResponse(
          await apiv1.listQueueRealms(
            apiParamsQuery({ family }, namePageQuery(cursor), requestOptions),
          ),
          "Unable to load queue realms for inventory",
        ),
    );
    return {
      domain: "queue",
      nextAfter: next_cursor,
      refusedCursor,
      unanswered,
      realms: realms.map((entry) => ({ realm: entry.realm, areas: [] })),
    };
  }
  if (!hasText(area)) {
    const { areas, next_cursor, refusedCursor, unanswered } = await loadNamePage(
      after,
      async (cursor) =>
        unwrapResponse(
          await apiv1.listQueueAreas(
            apiParamsQuery({ family, realm }, namePageQuery(cursor), requestOptions),
          ),
          `Unable to load queue areas for ${realm}`,
        ),
    );
    return {
      domain: "queue",
      nextAfter: next_cursor,
      refusedCursor,
      unanswered,
      realms: [
        {
          realm,
          areas: areas.map((entry) => ({ area: entry.area, resources: [], resourceEntries: [] })),
        },
      ],
    };
  }
  const { resources, next_cursor, refusedCursor, unanswered } = await loadNamePage(
    after,
    async (cursor) =>
      unwrapResponse(
        await apiv1.listQueueResources(
          apiParamsQuery({ area, family, realm }, namePageQuery(cursor), requestOptions),
        ),
        `Unable to load queue resources for ${realm}/${area}`,
      ),
  );
  const resourceEntries = resources.map((dto) => mapQueueResource(dto));
  return {
    domain: "queue",
    nextAfter: next_cursor,
    refusedCursor,
    unanswered,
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

// Without an answer from the broker, the change may or may not have taken effect.
function ensureDeadLetterChange<T>(response: ServiceResponse<T>, action: "replay" | "purge") {
  if (
    !response.ok &&
    response.kind !== "http" &&
    response.kind !== "request" &&
    (response.status === 0 || response.status >= 500)
  ) {
    throw new AppApiError(
      `The ${action} outcome is unknown: no answer from the broker was read. Refresh the dead letters before trying again.`,
      response.status,
      "unknown",
    );
  }
  ensureResponseOk(response, `Unable to ${action} dead-letter message`);
}

async function replayDeadLetter(
  resourceRef: QueueResourceRef,
  messageId: number,
  family: number,
  options: ServiceRequestOptions = {},
): Promise<boolean> {
  const response = await apiv1.replayQueueDeadLetter(
    apiParams(
      {
        area: resourceRef.area,
        family: apiRouteFamilySegment(family),
        message_id: messageId,
        realm: resourceRef.realm,
        resource: resourceRef.resource,
      },
      options,
    ),
  );
  ensureDeadLetterChange(response, "replay");
  return true;
}

async function purgeDeadLetter(
  resourceRef: QueueResourceRef,
  messageId: number,
  family: number,
  options: ServiceRequestOptions = {},
): Promise<boolean> {
  const response = await apiv1.purgeQueueDeadLetter(
    apiParams(
      {
        area: resourceRef.area,
        family: apiRouteFamilySegment(family),
        message_id: messageId,
        realm: resourceRef.realm,
        resource: resourceRef.resource,
      },
      options,
    ),
  );
  ensureDeadLetterChange(response, "purge");
  return true;
}

// Services are the app contract boundary: no Askr resources and no FetchResult leaks.
export const queueService = {
  getArea,
  getOverview,
  getRealm,
  listInventory,
  purgeDeadLetter,
  listDeadLetters,
  replayDeadLetter,
};
