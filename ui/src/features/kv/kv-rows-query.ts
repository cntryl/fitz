import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { kvService } from "./kv-service";
import type { KvResourceScope, KvRowsResult } from "./kv-models";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";

const kvRowsQueries = queryScope("kv");

export interface KvRowsQueryState {
  readonly cursor?: string | null;
  readonly limit: number;
  readonly startsWith: string;
}

export function kvRowsQueryKey(
  scope: KvResourceScope,
  state: KvRowsQueryState,
  family = currentRouteFamilySegment(),
) {
  return kvRowsQueries.key(
    "rows",
    family,
    scope.realm,
    scope.area,
    scope.resource,
    state.startsWith,
    state.cursor ?? null,
    state.limit,
  );
}

interface KvRowsQueryInput {
  readonly family: string;
  readonly scope: KvResourceScope;
  readonly state: KvRowsQueryState;
}

const kvRowsQuery = defineQuery<KvRowsQueryInput, KvRowsResult>({
  key: ({ family, scope, state }) => kvRowsQueryKey(scope, state, family),
  fetch: ({ family, scope, state }, { signal }) =>
    kvService.browseCommittedRows(scope, state, { routeFamily: family, signal }),
});

export function createKvRowsQuery(scope: KvResourceScope, state: KvRowsQueryState) {
  return createQuery(kvRowsQuery, { family: currentRouteFamilySegment(), scope, state });
}
