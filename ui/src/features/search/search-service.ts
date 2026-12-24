import { apiQuery, apiv1 } from "@/adapters";
import { unwrapResponse, type ServiceRequestOptions } from "@/shared/errors/api";
import { mapAdminSearchResponse } from "./search-mappers";
import type { AdminSearchRequest, AdminSearchResults } from "./search-models";
import { hasText } from "@/shared/present";

function routeFamilyParam(routeFamily: string | undefined) {
  return hasText(routeFamily) ? routeFamily : undefined;
}

async function searchAdminState(
  request: AdminSearchRequest,
  options: ServiceRequestOptions = {},
): Promise<AdminSearchResults> {
  const response = await apiv1.searchAdminState(
    apiQuery(
      {
        area: request.area,
        cursor: request.cursor,
        domain: request.domain,
        id: request.id,
        limit: request.limit,
        operation: request.operation,
        q: request.query || undefined,
        realm: request.realm,
        resource: request.resource,
        route_family: routeFamilyParam(request.routeFamily),
      },
      options,
    ),
  );

  const results = mapAdminSearchResponse(unwrapResponse(response, "Unable to search admin state"));
  return { ...results, id: request.id };
}

export const searchService = {
  searchAdminState,
};
