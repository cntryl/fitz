import { currentRoute } from "@askrjs/askr/router";
import { decodeRouteParam } from "@/components/shared/domain-resource-inventory-table";
import type { InventoryScope } from "./resource-service";

export function currentInventoryScope(): InventoryScope {
  const route = currentRoute();
  const params = route.params;
  return {
    realm: decodeRouteParam(params.realm),
    area: decodeRouteParam(params.area),
    after: route.query.get("after") || undefined,
  };
}
