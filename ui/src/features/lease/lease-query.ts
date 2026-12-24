import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { leaseService } from "./lease-service";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";
import type {
  LeaseAreaResourceRows,
  LeaseOverview,
  LeaseOwnershipSearchResult,
  LeaseRealmInventory,
} from "./lease-models";

const leaseQueries = queryScope("lease");

export const LEASE_OVERVIEW_KEY = leaseQueries.prefix("overview");
export const LEASE_INVENTORY_KEY = LEASE_OVERVIEW_KEY;

export function leaseOverviewQueryKey(family = currentRouteFamilySegment()) {
  return leaseQueries.key("overview", family);
}

export function leaseRealmQueryKey(realm: string, family = currentRouteFamilySegment()) {
  return leaseQueries.key("realm", family, realm);
}

export function leaseAreaQueryKey(
  realm: string,
  area: string,
  family = currentRouteFamilySegment(),
) {
  return leaseQueries.key("area", family, realm, area);
}

export function leaseResourceRowsQueryKey(
  realm: string,
  area: string,
  resource: string,
  limit = 0,
  family = currentRouteFamilySegment(),
) {
  return leaseQueries.key("resource-rows", family, realm, area, resource, String(limit ?? 0));
}

const leaseOverviewQuery = defineQuery<{ family: string }, LeaseOverview>({
  key: ({ family }) => leaseOverviewQueryKey(family),
  fetch: ({ family }, { signal }) => leaseService.getOverview({ routeFamily: family, signal }),
});

const leaseRealmQuery = defineQuery<{ family: string; realm: string }, LeaseRealmInventory>({
  key: ({ family, realm }) => leaseRealmQueryKey(realm, family),
  fetch: ({ family, realm }, { signal }) =>
    leaseService.listRealmResources(realm, { routeFamily: family, signal }),
});

const leaseAreaQuery = defineQuery<
  { area: string; family: string; realm: string },
  LeaseAreaResourceRows
>({
  key: ({ area, family, realm }) => leaseAreaQueryKey(realm, area, family),
  fetch: ({ area, family, realm }, { signal }) =>
    leaseService.listAreaResources(realm, area, { routeFamily: family, signal }),
});

interface LeaseResourceRowsQueryInput {
  readonly area: string;
  readonly family: string;
  readonly limit: number;
  readonly realm: string;
  readonly resource: string;
}

const leaseResourceRowsQuery = defineQuery<LeaseResourceRowsQueryInput, LeaseOwnershipSearchResult>(
  {
    key: ({ area, family, limit, realm, resource }) =>
      leaseResourceRowsQueryKey(realm, area, resource, limit, family),
    fetch: ({ area, family, limit, realm, resource }, { signal }) =>
      leaseService.searchRows({ area, limit, realm, resource, routeFamily: family }, { signal }),
  },
);

export function createLeaseOverviewQuery() {
  return createQuery(leaseOverviewQuery, { family: currentRouteFamilySegment() });
}

export function createLeaseRealmQuery(realm: string) {
  return createQuery(leaseRealmQuery, { family: currentRouteFamilySegment(), realm });
}

export function createLeaseAreaQuery(realm: string, area: string) {
  return createQuery(leaseAreaQuery, { area, family: currentRouteFamilySegment(), realm });
}

export function createLeaseResourceRowsQuery(request: {
  readonly realm: string;
  readonly area: string;
  readonly resource: string;
  readonly limit?: number;
}) {
  const limit = request.limit ?? 50;
  return createQuery(leaseResourceRowsQuery, {
    ...request,
    family: currentRouteFamilySegment(),
    limit,
  });
}
