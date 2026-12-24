function isContainer(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null;
}

/** The value under the keys of a parsed answer. Fails when a step on the way is missing. */
export function at(value: unknown, ...keys: readonly (string | number)[]): unknown {
  let current = value;
  for (const key of keys) {
    if (!isContainer(current)) throw new Error(`No object to read ${keys.join(".")} from`);
    current = current[key];
  }

  return current;
}

/** The list under the keys of a parsed answer. Fails when it is not a list. */
export function listAt(value: unknown, ...keys: readonly (string | number)[]): readonly unknown[] {
  const found = at(value, ...keys);
  if (!Array.isArray(found)) throw new TypeError(`Expected a list at ${keys.join(".")}`);
  return found;
}

/** The text under the keys of a parsed answer. Fails when it is not text. */
export function textAt(value: unknown, ...keys: readonly (string | number)[]): string {
  const found = at(value, ...keys);
  if (typeof found !== "string") throw new TypeError(`Expected text at ${keys.join(".")}`);
  return found;
}
