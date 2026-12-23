import { currentRoute } from "@askrjs/askr/router";
import type { InventoryScope } from "./resource-service";

export function currentInventoryScope(): InventoryScope {
  const route = currentRoute();
  const params = route.params;
  return {
    realm: params.realm,
    area: params.area,
    after: route.query.get("after") || undefined,
  };
}
