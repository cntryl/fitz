import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { searchService } from "./search-service";
import type { AdminSearchRequest, AdminSearchResults } from "./search-models";

const searchQueries = queryScope("search");
const adminSearchQuery = defineQuery<AdminSearchRequest, AdminSearchResults>({
  key: (request) =>
    searchQueries.key(
      "admin",
      request.query,
      request.routeFamily,
      request.domain,
      request.realm,
      request.area,
      request.resource,
      request.operation,
      request.limit ?? 50,
    ),
  fetch: (request, { signal }) => {
    if (!request.query.trim()) {
      return Promise.resolve({
        limit: request.limit ?? 50,
        query: "",
        results: [],
        routeFamily: request.routeFamily,
        total: 0,
        truncated: false,
      });
    }

    return searchService.searchAdminState(request, { signal });
  },
});

export function createAdminSearchQuery(request: AdminSearchRequest) {
  return createQuery(adminSearchQuery, request);
}

export type { AdminSearchRequest, AdminSearchResults } from "./search-models";
