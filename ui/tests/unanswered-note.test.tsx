import { describe, expect, it } from "vite-plus/test";
import { mockQuery } from "@askrjs/askr/testing";
import { mountRoute, pageSmokeMocks, queryOptions } from "./page-smoke/harness";
import {
  inventory,
  metricsOverview,
  queueInventory,
  queueResource,
  rpcOperation,
  rpcResource,
  systemOverview,
  topologyOverview,
} from "./page-smoke/fixtures";

const mocks = pageSmokeMocks();
const LATE = "Route families 3 did not answer in time, so recent changes may be missing";

const PAGES = [
  {
    name: "queue inventory",
    query: "queueInventory",
    data: { ...queueInventory, unanswered: { queue: LATE } },
    module: () => import("@/pages/app/queue"),
    path: "/admin/1/queue",
    routePath: "/admin/{family}/queue",
  },
  {
    name: "RPC inventory",
    query: "inventory",
    data: { ...inventory, unanswered: { rpc: LATE } },
    module: () => import("@/pages/app/rpc"),
    path: "/admin/1/rpc",
    routePath: "/admin/{family}/rpc",
  },
  {
    name: "queue resource",
    query: "queueResource",
    data: { ...queueResource.detail, unanswered: { queue: LATE } },
    module: () => import("@/pages/app/queue-resource"),
    path: "/admin/1/queue/default/ops/primary",
    routePath: "/admin/{family}/queue/{realm}/{area}/{resource}",
  },
  {
    name: "RPC resource",
    query: "rpcResource",
    data: { ...rpcResource, unanswered: { rpc: LATE } },
    module: () => import("@/pages/app/rpc-resource"),
    path: "/admin/1/rpc/default/ops/primary",
    routePath: "/admin/{family}/rpc/{realm}/{area}/{resource}",
  },
  {
    name: "RPC operation",
    query: "rpcOperation",
    data: { ...rpcOperation, calls: { ...rpcOperation.calls, unanswered: { rpc: LATE } } },
    module: () => import("@/pages/app/rpc-operation"),
    path: "/admin/1/rpc/default/ops/primary/get",
    routePath: "/admin/{family}/rpc/{realm}/{area}/{resource}/{operation}",
  },
  {
    name: "overview",
    query: "topology",
    data: { ...topologyOverview, unanswered: { queue: LATE } },
    module: () => import("@/pages/app/home"),
    path: "/admin/1",
    routePath: "/admin/{family}",
  },
  {
    name: "diagnostics",
    query: "system",
    data: { ...systemOverview, unanswered: { queue: LATE } },
    module: () => import("@/pages/app/diagnostics"),
    path: "/admin/1/diagnostics",
    routePath: "/admin/{family}/diagnostics",
  },
  {
    name: "metrics",
    query: "metrics",
    data: { ...metricsOverview, unanswered: { queue: LATE } },
    module: () => import("@/pages/app/metrics"),
    path: "/admin/1/metrics",
    routePath: "/admin/{family}/metrics",
  },
] as const;

describe("a route family that did not answer", () => {
  it.each(PAGES)("is named on the $name page", async (page) => {
    // Arrange
    const { default: Page } = await page.module();
    mocks.queryStates[page.query] = mockQuery(page.data, queryOptions());

    // Act
    const root = await mountRoute(page.path, page.routePath, Page);

    // Assert
    expect(root.textContent).toContain("May be out of date");
    expect(root.textContent).toContain(LATE);
  });

  it.each(PAGES)("adds nothing to the $name page of a healthy broker", async (page) => {
    // Arrange
    const { default: Page } = await page.module();

    // Act
    const root = await mountRoute(page.path, page.routePath, Page);

    // Assert
    expect(root.textContent).not.toContain("May be out of date");
  });
});

function notes(root: Readonly<Pick<Element, "textContent">>) {
  return root.textContent?.split("May be out of date").length - 1;
}

const OTHER = "Route families 3, 5 did not answer in time, so recent changes may be missing";

describe("a page whose sections read the same families", () => {
  it.each([
    ["the same families", LATE, 1],
    ["more families", OTHER, 3],
  ])("says once what the queue messages say about %s", async (_, messages, expected) => {
    // Arrange
    const { default: Page } = await import("@/pages/app/queue-resource");
    mocks.queryStates.queueResource = mockQuery(
      { ...queueResource.detail, unanswered: { queue: LATE } },
      queryOptions(),
    );
    mocks.queryStates.queueDeadLetters = mockQuery(
      { messages: [], truncated: false, unanswered: { queue: messages } },
      queryOptions(),
    );
    mocks.queryStates.queueInflight = mockQuery(
      { messages: [], unanswered: { queue: messages } },
      queryOptions(),
    );
    mocks.queryStates.queueTimeline = mockQuery(
      { ...queueResource.timeline, unanswered: { queue: messages } },
      queryOptions(),
    );

    // Act
    const root = await mountRoute(
      "/admin/1/queue/default/ops/primary?rows=1&timeline=1",
      "/admin/{family}/queue/{realm}/{area}/{resource}",
      Page,
    );

    // Assert
    expect(notes(root)).toBe(expected);
  });
});
