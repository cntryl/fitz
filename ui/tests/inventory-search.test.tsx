import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { cleanupApp, createSPA } from "@askrjs/askr/boot";
import { createRouteRegistry, route } from "@askrjs/askr/router";
import InventorySearch from "@/components/shared/inventory-search";
import { answerKey } from "@/features/search/search-answer";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";

const search = vi.hoisted(() => ({ data: null as unknown }));
vi.mock("@/features/search/search-query", () => ({
  createAdminSearchQuery: () => ({ data: search.data, error: null, refresh: vi.fn() }),
}));

async function mountSearch() {
  document.body.innerHTML = '<div id="app"></div>';
  window.history.pushState({}, "", "/");
  const root = document.querySelector("#app") as HTMLElement;
  await createSPA({
    root,
    registry: createRouteRegistry(() => {
      route("/", () => <InventorySearch domain="kv" realm="acme" text="or" />);
    }),
  });
  await new Promise<void>((resolve) => {
    queueMicrotask(() => resolve());
  });
  return root;
}

function answerFor(realm: string) {
  return {
    asked: answerKey({
      domain: "kv",
      query: "or",
      realm,
      routeFamily: currentRouteFamilySegment(),
    }),
    domains: [],
    limit: 50,
    query: "or",
    results: [],
    total: 0,
    truncated: false,
  };
}

describe("the answer of a domain page search", () => {
  afterEach(() => {
    cleanupApp("app");
    document.body.innerHTML = "";
  });

  it("is not taken from a search of the same text in another realm", async () => {
    // Arrange
    search.data = answerFor("globex");

    // Act
    const root = await mountSearch();

    // Assert
    expect(root.textContent).toContain("Searching...");
  });

  it("is shown when it answers this search", async () => {
    // Arrange
    search.data = answerFor("acme");

    // Act
    const root = await mountSearch();

    // Assert
    expect(root.textContent).not.toContain("Searching...");
  });
});
