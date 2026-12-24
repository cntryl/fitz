import { currentRoute } from "@askrjs/askr/router";
import type { InventoryScope } from "./resource-service";
import { routeNames } from "@/shared/navigation/route-names";
import { hasText } from "@/shared/present";

export function currentInventoryScope(): InventoryScope {
  const route = currentRoute();
  const params = routeNames(route);
  const after = route.query.get("after");
  return {
    realm: params.realm,
    area: params.area,
    after: hasText(after) ? after : undefined,
  };
}
