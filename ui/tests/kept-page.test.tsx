import { describe, expect, it } from "vite-plus/test";
import { state } from "@askrjs/askr";
import { mockQuery } from "@askrjs/askr/testing";
import { mountRoute, pageSmokeMocks, queryOptions } from "./page-smoke/harness";

const mocks = pageSmokeMocks();

const kvTables = {
  domain: "kv",
  realms: [
    {
      realm: "default",
      areas: [
        {
          area: "ops",
          resources: ["primary"],
          resourceEntries: [{ resource: "primary", estimatedRecordCount: 7 }],
        },
      ],
    },
  ],
};

describe("a domain list between two pages", () => {
  it("keeps the KV metric columns while the next page loads", async () => {
    // Arrange
    const { default: KvPage } = await import("@/pages/app/kv");
    let load: (() => void) | undefined;
    const root = await mountRoute(
      "/admin/1/kv/default/ops",
      "/admin/{family}/kv/{realm}/{area}",
      () => {
        const [loading, setLoading] = state(false);
        load = () => {
          setLoading(true);
        };
        const query = mockQuery(kvTables, queryOptions());
        mocks.queryStates.inventory = Object.defineProperty({ ...query }, "data", {
          get: () => (loading() ? null : kvTables),
        });
        return <KvPage />;
      },
    );

    // Act
    load!();
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });

    // Assert
    expect(root.querySelector('th[data-column-id="records"]')).toBeTruthy();
  });

  it("offers the first Stream page when a later one fails", async () => {
    // Arrange
    const { default: StreamPage } = await import("@/pages/app/stream");
    mocks.queryStates.streamInventory = mockQuery.error(
      new Error("broken"),
      undefined,
      queryOptions(),
    );

    // Act
    const root = await mountRoute("/admin/1/stream?after=c2", "/admin/{family}/stream", StreamPage);

    // Assert
    const buttons = Array.from(root.querySelectorAll("button"), (button) =>
      button.textContent?.trim(),
    );
    expect(buttons).toContain("First page");
  });
});
