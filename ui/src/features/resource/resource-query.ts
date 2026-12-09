import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { resourceService, type InventoryScope } from "./resource-service";
import type { DomainId, ResourceInventory } from "./resource-models";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";

const resourceQueries = queryScope("resource");
const resourceInventoryQuery = defineQuery<
  { domain: DomainId; family: string } & InventoryScope,
  ResourceInventory
>({
  key: ({ domain, family, realm, area, after }) =>
    resourceQueries.key("inventory", domain, family, realm ?? "", area ?? "", after ?? ""),
  fetch: ({ domain, family, realm, area, after }, { signal }) =>
    resourceService.getResourceInventory(domain, {
      routeFamily: family,
      realm,
      area,
      after,
      signal,
    }),
});

export function createResourceInventoryQuery(domain: DomainId, scope: InventoryScope = {}) {
  return createQuery(resourceInventoryQuery, {
    domain,
    family: currentRouteFamilySegment(),
    ...scope,
  });
}

export type { DomainId } from "./resource-models";
