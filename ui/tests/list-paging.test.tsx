import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";
import { cleanupApp, createSPA } from "@askrjs/askr/boot";
import { createRouteRegistry, currentRoute, route } from "@askrjs/askr/router";
import DomainInventoryPage from "@/components/shared/domain-inventory-page";
import { setRouteSearchQuery } from "@/components/shared/domain-resource-inventory-table";
import { queueService } from "@/features/queue/queue-service";
import { resourceService } from "@/features/resource/resource-service";
import { routeFamilyLinks } from "@/shared/navigation/domains";
import { mockFitzResponse } from "../dev/mock-api";

const mocks = vi.hoisted(() => {
  const domains = ["Lease", "Schedule", "Notice", "Rpc", "Queue"];
  const names = domains.flatMap((domain) =>
    ["Realms", "Areas", "Resources"].map((list) => `list${domain}${list}`),
  );
  const apiv1 = Object.fromEntries(names.map((name) => [name, vi.fn()]));
  return { apiv1, list: (name: string) => apiv1[name] };
});

vi.mock("@/adapters", () => ({
  apiParams: (params: unknown) => ({ params }),
  apiParamsQuery: (params: unknown, query: unknown) => ({ params, query }),
  apiv1: mocks.apiv1,
}));

const DOMAINS = [
  ["lease", "Lease"],
  ["schedule", "Schedule"],
  ["notice", "Notice"],
  ["rpc", "Rpc"],
] as const;

function answer(data: object) {
  return { ok: true, status: 200, data };
}

describe("the pages of a name list", () => {
  beforeEach(() => {
    window.history.pushState({}, "", "/admin/7/lease");
  });

  afterEach(() => {
    vi.clearAllMocks();
    window.history.pushState({}, "", "/");
  });

  it.each(DOMAINS)("asks %s for one page of realms, areas and resources", async (domain, name) => {
    // Arrange
    const realms = mocks.list(`list${name}Realms`);
    const areas = mocks.list(`list${name}Areas`);
    const resources = mocks.list(`list${name}Resources`);
    realms.mockResolvedValue(answer({ realms: [{ realm: "acme" }], next_cursor: "r2" }));
    areas.mockResolvedValue(answer({ areas: [{ area: "jobs" }], next_cursor: "a2" }));
    resources.mockResolvedValue(answer({ resources: [{ resource: "one" }] }));

    // Act
    const pages = [
      await resourceService.getResourceInventory(domain, { after: "r1" }),
      await resourceService.getResourceInventory(domain, { realm: "acme" }),
      await resourceService.getResourceInventory(domain, { realm: "acme", area: "jobs" }),
    ];

    // Assert
    expect(pages.map((page) => page.nextAfter)).toEqual(["r2", "a2", undefined]);
    expect(realms).toHaveBeenCalledWith({
      params: { family: "7" },
      query: { cursor: "r1", limit: 50 },
    });
    expect(resources).toHaveBeenCalledWith({
      params: { area: "jobs", family: "7", realm: "acme" },
      query: { cursor: undefined, limit: 50 },
    });
  });

  it("asks Queue for one page from the cursor", async () => {
    // Arrange
    mocks
      .list("listQueueAreas")
      .mockResolvedValue(answer({ areas: [{ area: "jobs" }], next_cursor: "a3" }));

    // Act
    const page = await queueService.listInventory({ realm: "acme", after: "a2" });

    // Assert
    expect(page.nextAfter).toBe("a3");
    expect(mocks.list("listQueueAreas")).toHaveBeenCalledWith({
      params: { family: "7", realm: "acme" },
      query: { cursor: "a2", limit: 50 },
    });
  });

  it("starts from the first page when the cursor in the address is refused", async () => {
    // Arrange
    mocks
      .list("listLeaseRealms")
      .mockResolvedValueOnce({
        ok: false,
        status: 400,
        kind: "http",
        error: { error: "Invalid cursor query parameter" },
      })
      .mockResolvedValue(answer({ realms: [{ realm: "acme" }] }));

    // Act
    const page = await resourceService.getResourceInventory("lease", { after: "other-family" });

    // Assert
    expect(page.realms.map((entry) => entry.realm)).toEqual(["acme"]);
    expect(page.refusedCursor).toBe("other-family");
  });
});

async function mountPage(url: string, inventory: Readonly<{ nextAfter?: string }>) {
  document.body.innerHTML = '<div id="app"></div>';
  window.history.pushState({}, "", url);
  const root = document.querySelector<HTMLElement>("#app")!;
  await createSPA({
    root,
    registry: createRouteRegistry(() => {
      route("/admin/7/lease", () => (
        <DomainInventoryPage
          domain="lease"
          emptyDescription="No lease resources are currently visible."
          errorTitle="Unable to load"
          eyebrow="Ownership"
          inventory={{ data: { realms: [], ...inventory }, refresh: vi.fn() }}
          loadingDescription="Loading"
          refreshLabel="Refresh"
          refreshingDescription="Refreshing"
          tableTitle="Resources"
          title="Lease inventory"
        />
      ));
    }),
  });
  await new Promise<void>((resolve) => {
    queueMicrotask(resolve);
  });
  return root;
}

function buttonLabels() {
  return Array.from(document.querySelectorAll("button"), (button) => button.textContent?.trim());
}

describe("the pager of a domain page", () => {
  afterEach(() => {
    cleanupApp("app");
    document.body.innerHTML = "";
    window.history.pushState({}, "", "/");
  });

  it("offers only the next page on the first one", async () => {
    // Arrange
    const url = "/admin/7/lease";

    // Act
    await mountPage(url, { nextAfter: "r2" });

    // Assert
    expect(buttonLabels()).toContain("Next page");
    expect(buttonLabels()).not.toContain("First page");
  });

  it("leads back from a page that rows have left empty", async () => {
    // Arrange
    const url = "/admin/7/lease?after=r2";

    // Act
    const root = await mountPage(url, {});

    // Assert
    expect(buttonLabels()).toContain("First page");
    expect(root.textContent).toContain("Nothing is left on this page.");
  });
});

describe("the search of a domain page", () => {
  afterEach(() => {
    window.history.pushState({}, "", "/");
  });

  it("goes back to the first page when it is cleared", () => {
    // Arrange
    window.history.pushState({}, "", "/admin/7/lease?after=r2&routeSearch=or");

    // Act
    setRouteSearchQuery("routeSearch", "");

    // Assert
    expect(window.location.search).toBe("");
  });
});

interface MockPage {
  readonly next_cursor?: string;
  readonly resources: readonly { readonly resource: string }[];
}

function isMockPage(value: unknown): value is MockPage {
  return typeof value === "object" && value !== null && "resources" in value;
}

function mockPage(query: string): MockPage {
  const list = "/api/v1/2/lease/realms/acme/areas/payments/resources";
  const body: unknown = JSON.parse(mockFitzResponse("GET", `${list}?${query}`)?.body ?? "null");
  if (!isMockPage(body)) throw new Error("Expected a page of resources");
  return body;
}

describe("choosing another Route Family", () => {
  afterEach(() => {
    cleanupApp("app");
    document.body.innerHTML = "";
    window.history.pushState({}, "", "/");
  });

  it("leaves the page position of the list behind", async () => {
    // Arrange
    document.body.innerHTML = '<div id="app"></div>';
    window.history.pushState({}, "", "/admin/7/lease?after=r2&routeSearch=or");
    const root = document.querySelector<HTMLElement>("#app")!;

    // Act
    await createSPA({
      root,
      registry: createRouteRegistry(() => {
        route("/admin/7/lease", () => <output>{routeFamilyLinks(currentRoute())("8")}</output>);
      }),
    });
    await new Promise<void>((resolve) => {
      queueMicrotask(resolve);
    });

    // Assert
    expect(root.textContent).toBe("/admin/8/lease?routeSearch=or");
  });
});

describe("the mock broker", () => {
  it("pages a name list from its cursor", () => {
    // Arrange
    const first = mockPage("limit=1");

    // Act
    const second = mockPage(`limit=1&cursor=${first.next_cursor}`);

    // Assert
    expect(second.resources).toHaveLength(1);
    expect(second.resources).not.toEqual(first.resources);
  });
});
