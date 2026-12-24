/**
 * The router leaves a doubly encoded separator as it stands in the URL, so a
 * name that holds the text "%2F" arrives as "%252F". Take that one level off.
 * A single "%2F" is a separator that the URL hid from the router and stays.
 */
function routeName(value: string) {
  return value.replace(/%25((?:25)*(?:2F|5C))/gi, "%$1");
}

/** The realm, area, resource and operation names of the current route. */
export function routeNames<Params extends Readonly<Record<string, string | undefined>>>(
  params: Params,
): Params {
  return Object.fromEntries(
    Object.entries(params).map(([key, value]) => [
      key,
      value === undefined ? value : routeName(value),
    ]),
  ) as Params;
}
