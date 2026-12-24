import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { createRouteRegistry, currentRoute, navigate, route } from "@askrjs/askr/router";
import { renderRoute, type RenderResult } from "@askrjs/askr/testing";
import { createOperatorScopeSnapshot, OperatorScope } from "@/shared/operator-scope";
import type { createQueueResourceQuery as CreateQueueResourceQuery } from "@/features/queue/queue-resource-query";
import { serviceContractMocks } from "./service-contract/setup";

const mocks = serviceContractMocks();
let mounted: RenderResult | null = null;
let renderedQuery: ReturnType<typeof CreateQueueResourceQuery> | null = null;
let queryFactory: typeof CreateQueueResourceQuery;

afterEach(() => {
  mounted?.cleanup();
  mounted = null;
  renderedQuery = null;
  window.history.pushState({}, "", "/");
});

function QueueFamilyProbe() {
  const activeRoute = currentRoute();
  const { area, realm, resource } = activeRoute.params;
  const query = queryFactory({ area, realm, resource });
  renderedQuery = query;
  return <p data-family={activeRoute.params.family}>{query.data?.resource ?? "loading"}</p>;
}

describe("routed family query binding", () => {
  it("keeps repeated paging parameters and the fragment when choosing a family", async () => {
    // Arrange
    const { default: RouteFamilySelectorPage } = await import("@/pages/app/route-family");
    const operator = createOperatorScopeSnapshot(
      { authenticated: true, routeFamilies: ["7"], routeFamiliesWildcard: false, username: "ops" },
      "",
    );
    const registry = createRouteRegistry(() => {
      route("/kv/{realm}/{area}", () => (
        <OperatorScope value={operator}>
          <RouteFamilySelectorPage />
        </OperatorScope>
      ));
    });

    // Act
    mounted = await renderRoute({
      registry,
      url: "/kv/ops%20team/area?cursorTrail=&cursorTrail=a%2Bb#rows",
    });

    // Assert
    expect(mounted.root.querySelector("a")?.getAttribute("href")).toBe(
      "/admin/7/kv/ops%20team/area?cursorTrail=&cursorTrail=a%2Bb#rows",
    );
  });

  it("preserves literal percent escapes in names across the page, links and request", async () => {
    // Arrange
    const { default: KvResourcePage } = await import("@/pages/app/kv-resource");
    const registry = createRouteRegistry(() => {
      route("/admin/{family}/kv/{realm}/{area}/{resource}", KvResourcePage);
    });

    // Act
    mounted = await renderRoute({
      registry,
      url: "/admin/7/kv/north%2520east/ops%20team/value%2541",
    });

    // Assert
    expect(mounted.root.querySelector("h1")?.textContent).toContain("value%41");
    expect(
      mounted.root.querySelector('a[href="/admin/7/kv/north%2520east"]')?.textContent,
    ).toContain("Realm: north%20east");
    expect(mocks.apiv1.getKvResource).toHaveBeenCalledWith(
      expect.objectContaining({
        params: { family: "7", realm: "north%20east", area: "ops team", resource: "value%41" },
      }),
    );
  });

  it.each(["primary", "secondary"])(
    "requests the destination family for resource %s while navigation stages before history commit",
    async (destinationResource) => {
      // Arrange
      queryFactory = (await import("@/features/queue/queue-resource-query"))
        .createQueueResourceQuery;
      const registry = createRouteRegistry(() => {
        route("/admin/{family}/queue/{realm}/{area}/{resource}", QueueFamilyProbe);
      });
      mounted = await renderRoute({
        registry,
        url: "/admin/7/queue/default/ops/primary",
      });
      await renderedQuery?.refresh();
      expect(mocks.apiv1.getQueueResource).toHaveBeenCalled();
      mocks.apiv1.getQueueResource.mockClear();

      // Act
      navigate(`/admin/8/queue/default/ops/${destinationResource}`, { scroll: "preserve" });
      await vi.waitFor(() => {
        expect(window.location.pathname).toBe(`/admin/8/queue/default/ops/${destinationResource}`);
      });
      await renderedQuery?.refresh();

      // Assert
      expect(mounted.root.querySelector("[data-family='8']")).not.toBeNull();
      expect(mocks.apiv1.getQueueResource.mock.calls[0]?.[0]).toEqual(
        expect.objectContaining({
          params: { area: "ops", family: "8", realm: "default", resource: destinationResource },
        }),
      );
    },
  );
});
