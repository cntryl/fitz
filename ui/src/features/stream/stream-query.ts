import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { streamService } from "./stream-service";
import type { StreamAreaRollup, StreamOverview, StreamRealmRollup } from "./stream-models";
import type { StreamInventoryPage, StreamRecordsResponse, StreamResourceDetail } from "@/adapters";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";

const streamQueries = queryScope("stream");

interface StreamInventoryInput {
  readonly after?: string;
  readonly area?: string;
  readonly family: string;
  readonly realm?: string;
}

const streamInventoryQuery = defineQuery<StreamInventoryInput, StreamInventoryPage>({
  key: ({ after, area, family, realm }) =>
    streamQueries.key("inventory", family, realm ?? "", area ?? "", after ?? ""),
  fetch: ({ family, ...scope }, { signal }) =>
    streamService.getInventoryPage(scope, { routeFamily: family, signal }),
});

export function createStreamInventoryQuery(scope: Omit<StreamInventoryInput, "family">) {
  return createQuery(streamInventoryQuery, { ...scope, family: currentRouteFamilySegment() });
}

export function streamRealmQueryKey(realm: string, family = currentRouteFamilySegment()) {
  return streamQueries.key("realm", family, realm);
}

export function streamAreaQueryKey(
  realm: string,
  area: string,
  family = currentRouteFamilySegment(),
) {
  return streamQueries.key("area", family, realm, area);
}

export function streamResourceQueryKey(
  request: {
    readonly area: string;
    readonly discriminator?: string;
    readonly fromOffset?: number;
    readonly limit?: number;
    readonly realm: string;
    readonly resource: string;
  },
  family = currentRouteFamilySegment(),
) {
  return streamQueries.key(
    "resource",
    family,
    request.realm,
    request.area,
    request.resource,
    String(request.fromOffset ?? 0),
    request.discriminator ?? "",
    String(request.limit ?? 50),
  );
}

const streamOverviewQuery = defineQuery<{ family: string }, StreamOverview>({
  key: ({ family }) => streamQueries.key("overview", family),
  fetch: ({ family }, { signal }) => streamService.getOverview({ routeFamily: family, signal }),
});

const streamRealmQuery = defineQuery<{ family: string; realm: string }, StreamRealmRollup>({
  key: ({ family, realm }) => streamRealmQueryKey(realm, family),
  fetch: ({ family, realm }, { signal }) =>
    streamService.getRealmRollup(realm, { routeFamily: family, signal }),
});

const streamAreaQuery = defineQuery<
  { area: string; family: string; realm: string },
  StreamAreaRollup
>({
  key: ({ area, family, realm }) => streamAreaQueryKey(realm, area, family),
  fetch: ({ area, family, realm }, { signal }) =>
    streamService.getAreaRollup(realm, area, { routeFamily: family, signal }),
});

interface StreamRecordsQueryInput {
  readonly area: string;
  readonly discriminator?: string;
  readonly family: string;
  readonly fromOffset?: number;
  readonly limit: number;
  readonly realm: string;
  readonly resource: string;
}

const streamResourceDetailQuery = defineQuery<
  { area: string; family: string; realm: string; resource: string },
  StreamResourceDetail
>({
  key: ({ area, family, realm, resource }) =>
    streamQueries.key("resource-detail", family, realm, area, resource),
  fetch: ({ family, ...scope }, { signal }) =>
    streamService.getResourceDetail({ ...scope, routeFamily: family }, { signal }),
});

const streamRecordsQuery = defineQuery<StreamRecordsQueryInput, StreamRecordsResponse>({
  key: ({ family, ...request }) => streamResourceQueryKey(request, family),
  fetch: ({ family, ...request }, { signal }) =>
    streamService.readResourceRecords({ ...request, routeFamily: family }, { signal }),
});

export function createStreamOverviewQuery() {
  return createQuery(streamOverviewQuery, { family: currentRouteFamilySegment() });
}

export function createStreamRealmQuery(realm: string) {
  return createQuery(streamRealmQuery, { family: currentRouteFamilySegment(), realm });
}

export function createStreamAreaQuery(realm: string, area: string) {
  return createQuery(streamAreaQuery, { area, family: currentRouteFamilySegment(), realm });
}

export function createStreamResourceQuery(scope: {
  readonly area: string;
  readonly realm: string;
  readonly resource: string;
}) {
  return createQuery(streamResourceDetailQuery, { ...scope, family: currentRouteFamilySegment() });
}

/** Records are data rows; create this query only once the operator asks for them. */
export function createStreamRecordsQuery(request: {
  readonly area: string;
  readonly discriminator?: string;
  readonly fromOffset?: number;
  readonly limit?: number;
  readonly realm: string;
  readonly resource: string;
}) {
  return createQuery(streamRecordsQuery, {
    ...request,
    family: currentRouteFamilySegment(),
    limit: request.limit ?? 50,
  });
}
