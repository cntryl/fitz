import { describe, expect, it } from "vite-plus/test";
import KvResourcePage from "@/pages/app/kv-resource";
import { domainResourceHref, domainResourceRoutePath } from "@/shared/navigation/domains";
import { mountRoute } from "./page-smoke/harness";

describe("resource names from the URL", () => {
  it("opens a resource whose name contains the text of an encoded separator", async () => {
    // Arrange
    const href = domainResourceHref(
      "kv",
      { realm: "default", area: "ops", resource: "a%2Fb%5Cc" },
      "1",
    );

    // Act
    const root = await mountRoute(href, domainResourceRoutePath("kv"), KvResourcePage);

    // Assert
    expect(root.textContent).toContain("a%2Fb%5Cc");
    expect(root.textContent).not.toContain("%25");
  });
});
