import type { RouteSnapshot } from "@askrjs/askr/router";
import { hasText } from "@/shared/present";
import { lastOf } from "@/shared/arrays";
import type { DeepReadonly } from "@/shared/types";

function decodeOnce(segment: string) {
  try {
    return decodeURIComponent(segment);
  } catch {
    // Only a hand-typed address gets here. The text as typed names nothing else.
    return segment;
  }
}

/**
 * The names in the current route, each decoded once from its own segment of the
 * path. `route.params` cannot give them: the router keeps an encoded separator
 * encoded and writes it in upper case, so `%2f` and `%2F` arrive the same.
 */
export function routeNames(
  route: DeepReadonly<Pick<RouteSnapshot, "matches" | "params" | "path">>,
): RouteSnapshot["params"] {
  const segments = route.path.split("/");
  const pattern = route.matches.length > 0 ? lastOf(route.matches).path.split("/") : [];
  const names: Record<string, string> = { ...route.params };

  pattern.forEach((part, index) => {
    const name = /^\{(.+)\}$/u.exec(part)?.[1];
    if (hasText(name) && name in names) names[name] = decodeOnce(segments[index]);
  });

  return names;
}
