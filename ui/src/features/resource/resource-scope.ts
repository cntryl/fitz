import { currentRoute } from "@askrjs/askr/router";
import type { InventoryScope } from "./resource-service";
import { routeNames } from "@/shared/navigation/route-names";

export function currentInventoryScope(): InventoryScope {
  const route = currentRoute();
  const params = routeNames(route.params);
  return {
    realm: params.realm,
    area: params.area,
    after: route.query.get("after") || undefined,
  };
}
