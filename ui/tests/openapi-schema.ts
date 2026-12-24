/** What of an answer does not match its schema in the OpenAPI document of the broker. */
export type SchemaNode = Readonly<Record<string, unknown>>;

export function isNode(value: unknown): value is SchemaNode {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function nodeAt(value: unknown, ...path: readonly string[]): SchemaNode | undefined {
  let current = value;
  for (const key of path) current = isNode(current) ? current[key] : undefined;
  return isNode(current) ? current : undefined;
}

function nodes(value: unknown): readonly SchemaNode[] {
  return Array.isArray(value) ? value.filter((one) => isNode(one)) : [];
}

function typeOf(value: unknown) {
  if (value === null) return "null";
  if (Array.isArray(value)) return "array";
  if (Number.isInteger(value)) return "integer";
  return typeof value;
}

function hasType(value: unknown, type: unknown): boolean {
  if (Array.isArray(type)) return type.some((one) => hasType(value, one));
  return typeOf(value) === type || (type === "number" && typeOf(value) === "integer");
}

export function createSchemaCheck(document: unknown) {
  function resolve(schema: SchemaNode): SchemaNode {
    const ref = schema["$ref"];
    if (typeof ref !== "string") return schema;
    const target = nodeAt(document, ...ref.replace("#/", "").split("/"));
    if (!target) throw new Error(`Unknown schema ${ref}`);
    return resolve(target);
  }

  function objectProblems(value: SchemaNode, schema: SchemaNode, at: string): string[] {
    const required: readonly unknown[] = Array.isArray(schema["required"])
      ? schema["required"]
      : [];
    const missing = required
      .filter((key) => typeof key === "string" && value[key] === undefined)
      .map((key) => `${at}.${String(key)} is missing`);
    const fields = Object.entries(value).flatMap(([key, field]) => {
      const known = nodeAt(schema, "properties", key) ?? nodeAt(schema, "additionalProperties");
      return known ? problems(field, known, `${at}.${key}`) : [];
    });
    return [...missing, ...fields];
  }

  function problems(value: unknown, node: SchemaNode, at: string): string[] {
    const schema = resolve(node);
    const found = nodes(schema["allOf"]).flatMap((part) => problems(value, part, at));
    const choices = [...nodes(schema["anyOf"]), ...nodes(schema["oneOf"])];
    if (choices.length > 0 && choices.every((one) => problems(value, one, at).length > 0)) {
      found.push(`${at} matches none of its choices`);
    }
    if (schema["type"] !== undefined && !hasType(value, schema["type"])) {
      return [...found, `${at} is ${typeOf(value)}, not ${JSON.stringify(schema["type"])}`];
    }
    const allowed = schema["enum"];
    if (Array.isArray(allowed) && !allowed.includes(value)) {
      found.push(`${at} is not one of ${allowed.join(", ")}`);
    }
    if (isNode(value)) found.push(...objectProblems(value, schema, at));
    const items = nodeAt(schema, "items");
    if (Array.isArray(value) && items) {
      found.push(...value.flatMap((item, index) => problems(item, items, `${at}[${index}]`)));
    }
    return found;
  }

  return problems;
}
