import { readFileSync } from "node:fs";
import { load } from "js-yaml";
import { describe, expect, it } from "vite-plus/test";
import { mockFitzResponse } from "../dev/mock-api";
import { routeFamilies } from "../dev/mock-api/fixtures";
import { createSchemaCheck, nodeAt } from "./openapi-schema";

const document = load(readFileSync("../public/openapi.yml", "utf8"));
const problems = createSchemaCheck(document);

const PARAMETERS: Readonly<Record<string, string>> = {
  area: "payments",
  operation: "ReconcileInvoice",
  realm: "acme",
  resource: "invoices",
};

const answers = Object.entries(nodeAt(document, "paths") ?? {}).flatMap(([path, item]) => {
  const schema = nodeAt(item, "get", "responses", "200", "content", "application/json", "schema");
  if (!schema) return [];
  // Each Route Family has its own answers in the mock.
  const urls = routeFamilies.map((family) =>
    path.replaceAll(/\{(\w+)\}/gu, (_, name: string) =>
      name === "family" ? family : (PARAMETERS[name] ?? name),
    ),
  );
  return [{ path, urls: [...new Set(urls)], schema }];
});

describe("the answers of the mock API", () => {
  it.each(answers)("to GET $path match the schema", ({ urls, schema }) => {
    // Arrange
    const responses = urls.map((url) => ({ url, response: mockFitzResponse("GET", url) }));

    // Act
    const found = responses.flatMap(({ url, response }) =>
      response?.status === 200
        ? problems(JSON.parse(response.body), schema, url)
        : [`${url} has status ${response?.status}: ${response?.body}`],
    );

    // Assert
    expect(found).toEqual([]);
  });
});
