import { inSequence } from "./sequence";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { cleanupApp, createSPA } from "@askrjs/askr/boot";
import { createRouteRegistry, group, type RouteHandler, route } from "@askrjs/askr/router";
import { click } from "@askrjs/askr/testing";
import { ThemeScope } from "@askrjs/themes/theme";
import AppLayout from "@/pages/app/_layout";
import RouteFamilySelectorPage from "@/pages/app/route-family";
import AuthLayout from "@/pages/auth/_layout";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import DomainDrilldownTable from "@/components/shared/domain-drilldown-table";
import DomainResourceInventoryTable from "@/components/shared/domain-resource-inventory-table";
import {
  domainResourceInventoryRows,
  PureDomainResourceInventoryTable,
  scopeDomainResourceInventoryRows,
} from "@/components/shared/domain-resource-inventory-table";
import DomainHeader from "@/components/shared/domain-header";
import { QueryEmptyState, QueryErrorState } from "@/components/shared/query-state";
import { domainLinks, pathWithRouteFamily } from "@/shared/navigation/domains";
import {
  createOperatorScopeSnapshot,
  OperatorScope,
  type OperatorScopeSnapshot,
} from "@/shared/operator-scope";

vi.mock("@/features/session/session-query", () => ({
  createCurrentSessionQuery: () => ({
    data: {
      authenticated: true,
      routeFamilies: ["1", "7"],
      routeFamiliesWildcard: false,
      username: "root",
    },
  }),
}));

vi.mock("@/features/topology/topology-query", () => ({
  createMessagingTopologyQuery: () => ({
    data: null,
    error: null,
    loading: false,
    refresh: vi.fn(),
    refreshing: false,
    stale: false,
  }),
}));

async function mount(handler: RouteHandler, path = "/") {
  cleanupApp("app");
  document.body.innerHTML = '<div id="app"></div>';
  window.history.pushState({}, "", path);

  const root = document.querySelector("#app");
  if (!root) {
    throw new Error("Missing test app root");
  }

  const themed: RouteHandler = (params, context) => (
    <ThemeScope defaultTheme="system" storageKey="fitz-admin-theme">
      {handler(params, context)}
    </ThemeScope>
  );
  await createSPA({
    root,
    registry: createRouteRegistry(() => {
      route(path, themed);
    }),
  });

  await new Promise<void>((resolve) => {
    queueMicrotask(resolve);
  });
  return root;
}

const serverSearch = (text: string) => <p>Server answer for {text}</p>;

const Workspace = () => (
  <DomainPageFrame>
    <section>Workspace</section>
  </DomainPageFrame>
);

afterEach(() => {
  cleanupApp("app");
  document.body.innerHTML = "";
});

describe("shared UI polish contracts", () => {
  it("renders route-family loading, error, and empty states", async () => {
    const base: OperatorScopeSnapshot = {
      retryRouteFamilies: vi.fn<() => void>(),
      routeFamilies: [],
      routeFamilyError: null,
      routeFamilyState: "loading",
      routeFamiliesWildcard: false,
      selectedRouteFamily: { description: "Select a family", id: "", label: "Select Route Family" },
      selectedRouteFamilyId: "",
    };

    await inSequence(["loading", "error", "empty"] as const, async (state) => {
      const snapshot = {
        ...base,
        routeFamilyError: state === "error" ? new Error("Family lookup failed") : null,
        routeFamilyState: state,
      };
      const root = await mount(() => (
        <OperatorScope value={snapshot}>
          <RouteFamilySelectorPage />
        </OperatorScope>
      ));

      expect(root.textContent).toContain(
        state === "loading"
          ? "Loading available Route Families"
          : state === "error"
            ? "Family lookup failed"
            : "No Route Families available",
      );
    });
  });

  it("uses the scoped URL as the only route-family selection state", async () => {
    const root = await mount(() => (
      <OperatorScope
        value={{
          retryRouteFamilies: vi.fn<() => void>(),
          routeFamilies: [{ description: "Authorized family", id: "7", label: "Route Family 7" }],
          routeFamilyError: null,
          routeFamilyState: "ready",
          routeFamiliesWildcard: false,
          selectedRouteFamily: {
            description: "Select a family",
            id: "",
            label: "Select Route Family",
          },
          selectedRouteFamilyId: "",
        }}
      >
        <RouteFamilySelectorPage />
      </OperatorScope>
    ));

    const link = root.querySelector('a[aria-label="Open workspace for Route Family 7"]');
    expect(link?.getAttribute("href")).toBe("/admin/7");
    expect(link?.getAttribute("role")).toBeNull();
    expect(link?.getAttribute("tabindex")).toBeNull();
    expect(link?.textContent?.trim()).toBe("Route Family 7");
    expect(link?.textContent).not.toContain("Authorized family");
    expect(root.querySelector('[data-slot="card"]')).toBeNull();
    expect(document.title).toBe("Select Route Family · Fitz Admin");
    expect(document.activeElement).toBe(root.querySelector("main#main-content"));
  });

  it("rejects a concrete URL family outside the authoritative wildcard session list", () => {
    const snapshot = createOperatorScopeSnapshot(
      {
        authenticated: true,
        routeFamilies: ["1"],
        routeFamiliesWildcard: true,
        username: "operator",
      },
      "42",
    );

    expect(snapshot.routeFamilyState).toBe("ready");
    expect(snapshot.routeFamiliesWildcard).toBe(true);
    expect(snapshot.routeFamilies.map((family) => family.id)).toEqual(["1"]);
    expect(snapshot.selectedRouteFamilyId).toBe("");
    expect(snapshot.selectedRouteFamily.label).toBe("Select Route Family");
  });
});

describe("shared UI polish contracts: route-family selection", () => {
  it("uses only session families for the selector", () => {
    const snapshot = createOperatorScopeSnapshot(
      {
        authRequired: true,
        authenticated: true,
        routeFamilies: ["1", "2", "3", "4", "5"],
        routeFamiliesWildcard: false,
        username: "root",
      },
      "",
    );

    expect(snapshot.routeFamilies.map((family) => family.id)).toEqual(["1", "2", "3", "4", "5"]);
  });

  it("renders an empty state instead of numeric entry for an empty wildcard session list", async () => {
    const root = await mount(() => (
      <OperatorScope
        value={{
          retryRouteFamilies: vi.fn<() => void>(),
          routeFamilies: [],
          routeFamilyError: null,
          routeFamilyState: "empty",
          routeFamiliesWildcard: true,
          selectedRouteFamily: {
            description: "Select a family",
            id: "",
            label: "Select Route Family",
          },
          selectedRouteFamilyId: "",
        }}
      >
        <RouteFamilySelectorPage />
      </OperatorScope>
    ));

    expect(root.textContent).toContain("No Route Families available");
    expect(root.querySelector("#wildcard-route-family")).toBeNull();
  });

  it("omits numeric Route Family entry when wildcard sessions have a concrete list", async () => {
    const root = await mount(() => (
      <OperatorScope
        value={{
          retryRouteFamilies: vi.fn<() => void>(),
          routeFamilies: [{ description: "Provisioned family", id: "1", label: "Route Family 1" }],
          routeFamilyError: null,
          routeFamilyState: "ready",
          routeFamiliesWildcard: true,
          selectedRouteFamily: {
            description: "Select a family",
            id: "",
            label: "Select Route Family",
          },
          selectedRouteFamilyId: "",
        }}
      >
        <RouteFamilySelectorPage />
      </OperatorScope>
    ));

    expect(root.textContent).toContain("Route Family 1");
    expect(root.querySelector("#wildcard-route-family")).toBeNull();
  });

  it("uses the page heading for the document title and moves focus to routed content", async () => {
    const root = await mount(
      () => (
        <DomainPageFrame>
          <DomainHeader
            compact={true}
            title="Queue inventory"
            description="Durable work resources."
            status={{
              detail: "Verbose generated status summary.",
              label: "Live",
              tone: "success",
            }}
          />
        </DomainPageFrame>
      ),
      "/admin/1/queue",
    );
    const main = root.querySelector("main#main-content");

    expect(document.title).toBe("Queue inventory · Fitz Admin");
    expect(document.title).not.toContain("Live");
    expect(root.textContent).not.toContain("Durable work resources.");
    expect(root.textContent).not.toContain("Verbose generated status summary.");
    expect(document.activeElement).toBe(main);
  });
});

describe("shared UI polish contracts: inventory search and actions", () => {
  it("clears route search through the owning URL-query callback", async () => {
    const onSearchChange = vi.fn<() => void>();
    const root = await mount(() => (
      <main>
        <PureDomainResourceInventoryTable
          domain="notice"
          emptyDescription="No routes"
          onRowOpen={vi.fn<() => void>()}
          onSearchChange={onSearchChange}
          rowHref={() => "/admin/1/notice/default/ops/primary"}
          rows={[{ area: "ops", realm: "default", resource: "primary" }]}
          searchValue="primary"
          title="Notice inventory"
        />
      </main>
    ));

    click(root.querySelector("button")!);
    expect(onSearchChange).toHaveBeenCalledWith("");
  });

  it("asks the server instead of filtering the loaded rows", async () => {
    // Arrange

    // Act
    const root = await mount(() => (
      <main>
        <DomainDrilldownTable<{ name: string }>
          emptyDescription="No routes"
          id="queue-inventory"
          onRowOpen={vi.fn<() => void>()}
          onSearchChange={vi.fn<() => void>()}
          primaryHeader="Route"
          primaryText={(row) => row.name}
          rowHref={(row) => `/admin/1/queue/${row.name}`}
          rowKey={(row) => row.name}
          rows={[{ name: "loaded-row" }]}
          searchValue="load"
          serverSearch={serverSearch}
          title="Realms"
        />
      </main>
    ));

    // Assert
    expect(root.textContent).toContain("Server answer for load");
    expect(root.textContent).not.toContain("loaded-row");
  });

  it("scopes resource inventory rows to the route hierarchy", () => {
    const rows = domainResourceInventoryRows({
      realms: [
        {
          realm: "acme",
          areas: [
            { area: "payments", resources: ["orders"] },
            { area: "support", resources: ["tickets"] },
          ],
        },
        {
          realm: "globex",
          areas: [{ area: "payments", resources: ["billing"] }],
        },
      ],
    });

    expect(scopeDomainResourceInventoryRows(rows, { realm: "acme" })).toEqual([
      { area: "payments", realm: "acme", resource: "orders" },
      { area: "support", realm: "acme", resource: "tickets" },
    ]);
    expect(scopeDomainResourceInventoryRows(rows, { area: "payments", realm: "acme" })).toEqual([
      { area: "payments", realm: "acme", resource: "orders" },
    ]);
  });

  it("disables and marks a refresh action busy while refreshing", async () => {
    const root = await mount(() => (
      <main>
        <DomainHeader
          title="Queue inventory"
          description="Durable work resources."
          primaryAction={{
            busy: true,
            disabled: true,
            label: "Refresh queue",
            onPress: vi.fn<() => void>(),
          }}
        />
      </main>
    ));
    const refresh = root.querySelector('button[aria-label="Refresh queue"]');

    expect(refresh?.getAttribute("aria-busy")).toBe("true");
    expect(refresh?.hasAttribute("disabled")).toBe(true);
  });
});

describe("shared UI polish contracts: route-family shell", () => {
  it("renders a route family selector when the URL has no valid family", async () => {
    const root = await mount(
      () => (
        <AppLayout>
          <DomainPageFrame>
            <section>Workspace</section>
          </DomainPageFrame>
        </AppLayout>
      ),
      "/admin",
    );

    expect(root.querySelector("main#main-content")?.textContent).toContain("Select Route Family");
    expect(root.textContent).not.toContain("Workspace");
    expect(root.querySelector('nav[aria-label="Primary navigation"]')).toBeNull();
    expect(root.querySelector('a[href="/admin/1"]')?.textContent).toContain("Route Family 1");
    expect(root.querySelector('a[href="/admin/7"]')?.textContent).toContain("Route Family 7");
    expect(root.querySelector('[data-slot="card"]')).toBeNull();
  });

  it("renders a dedicated 404 for base and nested unavailable route families", async () => {
    await inSequence(["/admin/6", "/admin/6/queue"], async (path) => {
      const root = await mount(
        () => (
          <AppLayout>
            <DomainPageFrame>
              <section>Workspace content</section>
            </DomainPageFrame>
          </AppLayout>
        ),
        path,
      );

      expect(root.querySelector("main#main-content")?.textContent).toContain(
        "Route Family not found",
      );
      expect(root.querySelector("main#main-content")?.textContent).toContain("404");
      expect(root.querySelector('main#main-content a[href="/admin"]')?.textContent).toContain(
        "Back to Route Families",
      );
      expect(root.querySelector('nav[aria-label="Primary navigation"]')).toBeNull();
      expect(root.textContent).not.toContain("Workspace content");
      expect(document.title).toBe("Route Family not found · Fitz Admin");
    });
  });

  it("exposes accessible shell controls and route-family navigation", async () => {
    const root = await mount(
      () => (
        <AppLayout>
          <DomainPageFrame>
            <section>Workspace</section>
          </DomainPageFrame>
        </AppLayout>
      ),
      "/admin/1",
    );

    const skipLink = root.querySelector('a[href="#main-content"]');
    const main = root.querySelector("main#main-content");
    const themeToggle = root.querySelector('button[aria-label="Toggle color theme"]');
    const routeFamilySelector = root.querySelector('button[aria-label="Route Family selector"]');

    expect(root.textContent).toContain("Fitz");
    expect(root.textContent).toContain("Admin");
    expect(routeFamilySelector?.getAttribute("aria-label")).toBe("Route Family selector");
    expect(skipLink?.textContent).toContain("Skip to main content");
    expect(main?.getAttribute("tabindex")).toBe("-1");
    expect(root.querySelectorAll("main")).toHaveLength(1);
    expect(root.querySelector('footer [href="https://github.com/cntryl/fitz"]')).toBeTruthy();
    expect(root.querySelector('footer [href="https://github.com/cntryl/fitz-ts"]')).toBeTruthy();
    expect(root.querySelector('footer [href="https://github.com/cntryl/fitz-go"]')).toBeTruthy();
    expect(root.textContent).toContain("fitz-ts");
    expect(root.textContent).toContain("fitz-go");
    expect(themeToggle).toBeTruthy();
    expect(routeFamilySelector).toBeTruthy();
    expect(root.querySelector('form[role="search"]')).toBeNull();
    const signOut = root.querySelector('a[aria-label="Sign out"]');
    expect(signOut?.getAttribute("href")).toBe("/logout");
    expect(root.textContent).not.toContain("Administration");
    expect(
      root
        .querySelector('[aria-label="Primary navigation"] a[href="/admin/1"]')
        ?.getAttribute("aria-current"),
    ).toBe("page");

    click(routeFamilySelector!);
    await new Promise<void>((resolve) => {
      queueMicrotask(resolve);
    });

    expect(document.body.textContent).toContain("Route Family 7");

    expect(root.querySelector('button[aria-label="Account menu"]')).toBeNull();
  });
});

describe("shared UI polish contracts: navigation", () => {
  it("updates every sidebar link when the Route Family changes", async () => {
    cleanupApp("app");
    document.body.innerHTML = '<div id="app"></div>';
    window.history.pushState({}, "", "/admin/1/queue");
    const root = document.querySelector("#app");

    if (!root) throw new Error("Missing test app root");

    const registry = createRouteRegistry(() => {
      group({ layout: AppLayout }, () => {
        route("/admin/{family}", Workspace);
        route("/admin/{family}/queue", Workspace);
      });
    });

    await createSPA({ root, registry });
    root.querySelector<HTMLButtonElement>('button[aria-label="Route Family selector"]')?.click();
    await new Promise<void>((resolve) => {
      queueMicrotask(resolve);
    });
    document.body
      .querySelector<HTMLButtonElement>('.operator-route-family-option[data-route-family="7"]')
      ?.click();

    await vi.waitFor(() => {
      expect(window.location.pathname).toBe("/admin/7/queue");
    });
    await vi.waitFor(() => {
      expect(
        root
          .querySelector('button[aria-label="Route Family selector"]')
          ?.getAttribute("aria-expanded"),
      ).toBe("false");
    });
    expect(document.body.querySelector('[role="menu"]')).toBeNull();
    await vi.waitFor(() => {
      expect(root.querySelector('[aria-label="Primary navigation"]')).not.toBeNull();
    });

    const sidebarHrefs = Array.from(
      root.querySelectorAll<HTMLAnchorElement>(
        '[aria-label="Primary navigation"] a[data-slot="sidebar-menu-button"]',
      ),
      (link) => link.getAttribute("href") ?? "",
    ).toSorted((first, second) => first.localeCompare(second));
    const expectedHrefs = [
      "/admin/7",
      "/admin/7/diagnostics",
      "/admin/7/metrics",
      "/admin/7/sessions",
      ...domainLinks.map((link) => `/admin/7/${link.segment}`),
    ].toSorted((first, second) => first.localeCompare(second));

    expect(sidebarHrefs).toEqual(expectedHrefs);
    expect(
      root
        .querySelector('a[data-slot="sidebar-menu-button"][href="/admin/7/queue"]')
        ?.getAttribute("aria-current"),
    ).toBe("page");
  });

  it("renders Sessions directly beneath the Route Family breadcrumb", async () => {
    const root = await mount(
      () => (
        <AppLayout>
          <DomainPageFrame>
            <section>Sessions content</section>
          </DomainPageFrame>
        </AppLayout>
      ),
      "/admin/1/sessions",
    );
    const breadcrumbs = root.querySelector('[aria-label="Resource hierarchy"]');

    expect(breadcrumbs?.textContent).toContain("Route Family 1");
    expect(breadcrumbs?.textContent).toContain("Sessions");
    expect(breadcrumbs?.textContent).not.toContain("Settings");
  });
});

describe("shared UI polish contracts: breadcrumbs and states", () => {
  it("labels Route Family, realm, area, and resource as separate breadcrumb scopes", async () => {
    const root = await mount(
      () => (
        <AppLayout>
          <DomainPageFrame>
            <section>Resource content</section>
          </DomainPageFrame>
        </AppLayout>
      ),
      "/admin/1/kv/default/operations/primary",
    );
    const breadcrumbs = root.querySelector('[aria-label="Resource hierarchy"]');

    expect(breadcrumbs?.textContent).toContain("Route Family 1");
    expect(breadcrumbs?.textContent).toContain("Realm: default");
    expect(breadcrumbs?.textContent).toContain("Area: operations");
    expect(breadcrumbs?.textContent).toContain("Resource: primary");
  });

  it("renders auth content in a focusable main without app navigation", async () => {
    const root = await mount(
      () => (
        <AuthLayout>
          <section>Auth page</section>
        </AuthLayout>
      ),
      "/login",
    );

    expect(root.querySelector("main#main-content")?.textContent).toContain("Auth page");
    expect(root.querySelector("main#main-content")?.getAttribute("tabindex")).toBe("-1");
    expect(root.querySelector("header, footer")).toBeNull();
  });

  it("exposes individual domain pages from the app sidebar", async () => {
    const root = await mount(
      () => (
        <AppLayout>
          <DomainPageFrame>
            <section>Workspace</section>
          </DomainPageFrame>
        </AppLayout>
      ),
      "/admin/1",
    );

    const routeFamilySelector = root.querySelector('button[aria-label="Route Family selector"]');
    const contentBeforeOpen = root.querySelector('[data-slot="dropdown-content"]');

    expect(routeFamilySelector).toBeTruthy();
    expect(contentBeforeOpen).toBeNull();

    for (const link of domainLinks) {
      const item = root.querySelector(`a[href="${pathWithRouteFamily(link.href, "1")}"]`);

      expect(item?.textContent).toContain(link.title);
    }
  });

  it("renders routed children inside one main landmark", async () => {
    const root = await mount(
      () => (
        <AppLayout>
          <DomainPageFrame>
            <section>Workspace</section>
          </DomainPageFrame>
        </AppLayout>
      ),
      "/admin/1",
    );

    expect(root.querySelectorAll("main#main-content")).toHaveLength(1);
    expect(root.querySelector("main#main-content")?.textContent).toContain("Workspace");
  });

  it("renders empty and failure states with an accessible error alert", async () => {
    const root = await mount(() => (
      <main>
        <QueryEmptyState title="No resources" description="Nothing is visible." />
        <QueryErrorState title="Unable to load" error={new Error("Network failed")} />
      </main>
    ));

    expect(root.textContent).toContain("No resources");
    expect(root.textContent).toContain("Network failed");
    expect(root.querySelector('[role="alert"]')).toBeTruthy();
  });
});

describe("shared UI polish contracts: resource inventory", () => {
  it("renders resource inventory records with scoped navigation", async () => {
    const root = await mount(() => (
      <main>
        <DomainResourceInventoryTable
          domain="kv"
          title="Resource inventory"
          emptyDescription="No resources are visible."
          inventory={{
            realms: [
              {
                realm: "default",
                areas: [
                  {
                    area: "ops",
                    resources: ["primary"],
                    resourceEntries: [
                      {
                        estimatedRecordCount: 300,
                        resource: "primary",
                      },
                    ],
                  },
                ],
              },
            ],
          }}
          metricColumns={[
            {
              id: "records",
              header: "Records",
              cell: (row) => row.estimatedRecordCount ?? "--",
            },
          ]}
        />
      </main>
    ));

    expect(root.textContent).toContain("Resource inventory");
    expect(root.textContent).toContain("Route");
    expect(root.textContent).toContain("Records");
    expect(root.textContent).toContain("300");
    expect(root.textContent).toContain("kv://default/ops/primary");
    expect(root.querySelector('a[href="/admin/1/kv/default/ops/primary"]')).toBeTruthy();
  });

  it("links operation-bearing inventory rows to their resource first", async () => {
    await inSequence(["notice", "schedule", "rpc"] as const, async (domain) => {
      const root = await mount(() => (
        <main>
          <DomainResourceInventoryTable
            domain={domain}
            title="Resource inventory"
            emptyDescription="No resources are visible."
            inventory={{
              realms: [
                {
                  realm: "default",
                  areas: [
                    {
                      area: "ops",
                      resources: ["primary"],
                      resourceEntries: [
                        {
                          operation: "handoff",
                          resource: "primary",
                        },
                      ],
                    },
                  ],
                },
              ],
            }}
          />
        </main>
      ));

      expect(root.querySelector(`a[href="/admin/1/${domain}/default/ops/primary"]`)).toBeTruthy();
      expect(
        root.querySelector(`a[href="/admin/1/${domain}/default/ops/primary/handoff"]`),
      ).toBeNull();
    });
  });
});

describe("shared UI polish contracts: sort icons", () => {
  it("uses accessible icons instead of visible sort-state prose", async () => {
    const root = await mount(() => (
      <main>
        <PureDomainResourceInventoryTable
          domain="queue"
          emptyDescription="No routes"
          metricColumns={[
            {
              id: "ready",
              header: "Ready",
              cell: () => 3,
              sortValue: () => 3,
            },
          ]}
          onRowOpen={vi.fn<() => void>()}
          onSearchChange={vi.fn<() => void>()}
          rowHref={() => "/admin/1/queue/default/ops/primary"}
          rows={[{ area: "ops", realm: "default", resource: "primary" }]}
          searchValue=""
          title="Queue inventory"
        />
      </main>
    ));
    const sort = root.querySelector('button[aria-label="Sort by Ready, not sorted"]');

    expect(sort?.querySelector('[data-slot="icon"]')).toBeTruthy();
    expect(sort?.textContent).toBe("Ready");
    expect(root.textContent).not.toContain("route order");

    click(sort!);
    await new Promise<void>((resolve) => {
      queueMicrotask(resolve);
    });
    expect(root.querySelector('button[aria-label="Sort by Ready, descending"]')).toBeTruthy();
  });
});
