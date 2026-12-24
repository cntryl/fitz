import { describe, expect, it } from "vite-plus/test";
import { mockQuery } from "@askrjs/askr/testing";
import { mountRoute, pageSmokeMocks, queryOptions } from "./page-smoke/harness";
import { queueInventory } from "./page-smoke/fixtures";

const mocks = pageSmokeMocks();

const LISTS = [
  { name: "with rows", url: "/admin/1/queue", inventory: queueInventory },
  { name: "without rows", url: "/admin/1/queue", inventory: { ...queueInventory, realms: [] } },
  {
    name: "with a search answer",
    url: "/admin/1/queue?routeSearch=or",
    inventory: queueInventory,
  },
] as const;

describe("the search field of a list", () => {
  it.each(LISTS)("names an element of the page $name", async ({ url, inventory }) => {
    // Arrange
    const { default: QueuePage } = await import("@/pages/app/queue");
    mocks.queryStates.queueInventory = mockQuery(inventory, queryOptions());

    // Act
    const root = await mountRoute(url, "/admin/{family}/queue", QueuePage);

    // Assert
    const target = root.querySelector('input[type="search"]')?.getAttribute("aria-controls");
    expect(document.querySelector(`#${target}`)).toBeTruthy();
  });
});
