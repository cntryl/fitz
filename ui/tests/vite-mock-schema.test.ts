import { readFileSync } from "node:fs";
import { load } from "js-yaml";
import { describe, expect, it } from "vite-plus/test";
import { mockFitzResponse } from "../dev/mock-api";
import { createSchemaCheck, nodeAt } from "./openapi-schema";

const document = load(readFileSync("../public/openapi.yml", "utf8"));
const problems = createSchemaCheck(document);

const PARAMETERS: Readonly<Record<string, string>> = {
  area: "payments",
  family: "1",
  operation: "ReconcileInvoice",
  realm: "acme",
  resource: "invoices",
};

const answers = Object.entries(nodeAt(document, "paths") ?? {}).flatMap(([path, item]) => {
  const schema = nodeAt(item, "get", "responses", "200", "content", "application/json", "schema");
  if (!schema) return [];
  const url = path.replaceAll(/\{(\w+)\}/gu, (_, name: string) => PARAMETERS[name] ?? name);
  return [{ path, url, schema }];
});

describe("the answers of the mock API", () => {
  it.each(answers)("to GET $path match the schema", ({ url, schema }) => {
    // Arrange
    const response = mockFitzResponse("GET", url);

    // Act
    const found =
      response?.status === 200
        ? problems(JSON.parse(response.body), schema, "answer")
        : [`status ${response?.status}: ${response?.body}`];

    // Assert
    expect(found).toEqual([]);
  });
});
