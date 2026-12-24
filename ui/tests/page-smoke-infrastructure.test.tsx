import { describe, expect, it, vi } from "vite-plus/test";
import { click, mockQuery, submit, type } from "@askrjs/askr/testing";
import { mountRoute, pageSmokeMocks, queryOptions } from "./page-smoke/harness";
import { diagnostics, systemOverview, topologyOverview } from "./page-smoke/fixtures";

const mocks = pageSmokeMocks();

const suggestion = (priority: number, endpoint: string) => ({
  endpoint,
  mcp_tool: { arguments: {}, name: "inspect_resource_detail" },
  priority,
  rationale: "Calls are waiting.",
  remediation: "Check the workers.",
  title: `Suggestion ${priority}`,
});

describe("admin infrastructure smoke tests", () => {
  it("renders the status-first dashboard sections", async () => {
    const { default: Home } = await import("@/pages/app/home");

    const root = await mountRoute("/", "/", Home);
    const text = root.textContent ?? "";

    expect(text).toContain("Fitz status");
    expect(text).toContain("Current status");
    expect(text).toContain("Issues");
    expect(text).toContain("Actionable signals only");
    expect(text).toContain("Queue blocked");
    expect(text).toContain("Schedule pending claims");
    expect(text).toContain("Open Queue");
    expect(root.querySelector('[aria-label="Domain health"]')).toBeNull();
    expect(text).toContain("Broker vitals");
    expect(text).toContain("Router pressure");
    expect(text).not.toContain("Messaging flow");
    expect(text).not.toContain("Flow inspector");

    const orderedSections = ["Current status", "Issues", "Broker vitals"];
    let cursor = -1;
    for (const section of orderedSections) {
      const index = text.indexOf(section, cursor + 1);
      expect(index).toBeGreaterThan(cursor);
      cursor = index;
    }
  });
  it("renders diagnostics as the infrastructure-internals console", async () => {
    const diagnosticsWithSuggestion = {
      ...diagnostics,
      incident_summary: {
        ...diagnostics.incident_summary,
        confidence: 0.82,
        explanation: "Queue backlog is increasing while RPC workers are saturated.",
        recommended_next_query: "Inspect queues",
        severity: "medium",
        status: "degraded",
        suggested_next_queries: [
          {
            endpoint: "/api/v1/queue/stats",
            mcp_tool: { arguments: {}, name: "get_global_stats" },
            priority: 1,
            rationale: "Queue backlog is the top broker-visible pressure signal.",
            remediation: "Open Queue and inspect ready, inflight, and DLQ pressure.",
            title: "Inspect queue pressure",
          },
        ],
        title: "Queue pressure",
      },
    };

    mocks.queryStates.system = mockQuery(
      {
        ...systemOverview,
        diagnostics: diagnosticsWithSuggestion,
      },
      queryOptions(),
    );
    mocks.queryStates.topology = mockQuery(
      {
        ...topologyOverview,
        diagnostics: diagnosticsWithSuggestion,
      },
      queryOptions(),
    );

    const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
    const root = await mountRoute(
      "/admin/1/diagnostics",
      "/admin/{family}/diagnostics",
      DiagnosticsPage,
    );
    const text = root.textContent ?? "";

    expect(text).toContain("Diagnostics console");
    expect(text).toContain("Infrastructure signals");
    expect(text).toContain("Domain internals");
    expect(text).toContain("Structured metrics");
    expect(text).toContain("Storage health");
    expect(text).toContain("Not exposed");
    expect(text).toContain("Hotspots");
    expect(text).toContain("Suggested queries");
    expect(text).toContain("Inspect queue pressure");
    expect(text).toContain("/api/v1/queue/stats");
    expect(text).toContain("Metric families");
    expect(text).toContain("fitz_rpc_latency_histogram");
    expect(root.querySelector('a[href="/admin/1/sessions"]')).toBeTruthy();
    expect(root.querySelector('a[href="/admin/1/metrics"]')).toBeTruthy();
    expect(root.querySelector('a[href="/api/v1/queue/stats"]')).toBeTruthy();
  });
});

describe("admin infrastructure smoke tests: diagnostics actions", () => {
  it("links a suggested resource address to the admin page of its own route family", async () => {
    const resource = "/api/v1/7/rpc/realms/prod%20east/areas/api/resources/users";
    const withSuggestions = {
      ...diagnostics,
      incident_summary: {
        ...diagnostics.incident_summary,
        suggested_next_queries: [
          suggestion(1, `${resource}/operations/get`),
          suggestion(2, "/api/v1/all/metrics"),
        ],
      },
    };
    mocks.queryStates.system = mockQuery(
      { ...systemOverview, diagnostics: withSuggestions },
      queryOptions(),
    );
    mocks.queryStates.topology = mockQuery(
      { ...topologyOverview, diagnostics: withSuggestions },
      queryOptions(),
    );

    const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
    const root = await mountRoute(
      "/admin/1/diagnostics",
      "/admin/{family}/diagnostics",
      DiagnosticsPage,
    );

    expect(root.querySelector('a[href="/admin/7/rpc/prod%20east/api/users/get"]')).toBeTruthy();
    expect(root.querySelector(`a[href="${resource}/operations/get"]`)).toBeNull();
    expect(root.querySelector('a[href="/api/v1/all/metrics"]')).toBeNull();
  });
  it("refreshes every diagnostics source from the page action", async () => {
    const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
    mocks.refresh.mockClear();
    const root = await mountRoute(
      "/admin/1/diagnostics",
      "/admin/{family}/diagnostics",
      DiagnosticsPage,
    );

    const refresh = root.querySelector<HTMLButtonElement>(
      'button[aria-label="Refresh diagnostics"]',
    );
    if (refresh) click(refresh);

    expect(mocks.refresh).toHaveBeenCalledTimes(3);
  });
  it("keeps loaded diagnostics available while topology is pending", async () => {
    // Arrange
    const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
    mocks.queryStates.topology = mockQuery.loading(queryOptions());

    // Act
    const root = await mountRoute(
      "/admin/1/diagnostics",
      "/admin/{family}/diagnostics",
      DiagnosticsPage,
    );

    // Assert
    const signals = root.querySelector('table[aria-label="Infrastructure diagnostic signals"]');
    expect(signals?.textContent).toContain("Connections");
    expect(signals?.querySelector('[data-slot="skeleton"]')).toBeTruthy();
    expect(root.querySelector('#diagnostic-hotspots [role="status"]')?.textContent).toContain(
      "Loading topology hotspots",
    );
    expect(root.textContent).toContain("fitz_rpc_latency_histogram");
  });
});

describe("admin infrastructure smoke tests: diagnostics search", () => {
  it("marks diagnostics partial when secondary inputs fail", async () => {
    const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
    mocks.queryStates.metrics = mockQuery.error(
      new Error("metrics unavailable"),
      undefined,
      queryOptions(),
    );
    mocks.queryStates.topology = mockQuery.error(
      new Error("topology unavailable"),
      undefined,
      queryOptions(),
    );
    const root = await mountRoute(
      "/admin/1/diagnostics",
      "/admin/{family}/diagnostics",
      DiagnosticsPage,
    );
    expect(root.textContent).toContain("Partial");
    expect(root.textContent).toContain("metrics unavailable");
    expect(root.textContent).toContain("topology unavailable");
    expect(
      root.querySelector('table[aria-label="Infrastructure diagnostic signals"]')?.textContent,
    ).toContain("Unavailable");
    expect(root.querySelector('[data-slot="skeleton"]')).toBeNull();
  });
  it("waits for a submitted search before mounting the diagnostics query", async () => {
    // Arrange
    const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
    const { createAdminSearchQuery } = await import("@/features/search/search-query");
    const root = await mountRoute(
      "/admin/1/diagnostics",
      "/admin/{family}/diagnostics",
      DiagnosticsPage,
    );

    // Act
    type(root.querySelector<HTMLInputElement>("#diagnostics-query")!, "orders");

    // Assert
    expect(createAdminSearchQuery).not.toHaveBeenCalled();
    expect(root.querySelector("[data-diagnostics-search-results]")).toBeNull();
    expect(window.location.search).toBe("");
  });

  it("searches diagnostics through the URL and opens a family-scoped result", async () => {
    const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
    const root = await mountRoute(
      "/admin/1/diagnostics",
      "/admin/{family}/diagnostics",
      DiagnosticsPage,
    );
    const input = root.querySelector<HTMLInputElement>('input[aria-label="Search diagnostics"]');
    const form = root.querySelector('form[role="search"]');

    if (input) {
      type(input, "orders");
    }
    if (form instanceof HTMLFormElement) submit(form);

    await vi.waitFor(() => {
      const searchResults = root.querySelector<HTMLElement>("[data-diagnostics-search-results]");

      expect(window.location.search).toBe("?q=orders");
      expect(searchResults?.hidden).toBe(false);
      expect(searchResults?.textContent).toContain("Search results");
      expect(
        searchResults?.querySelector(
          '[aria-label="Admin search results"] a[href="/admin/1/sessions"]',
        ),
      ).toBeTruthy();
      expect(
        searchResults?.querySelector(
          '[aria-label="Admin search results"] a[href="/admin/1/kv/acme"]',
        ),
      ).toBeTruthy();
    });
  });
  it("keeps dashboard behavior visible while refresh is in flight", async () => {
    const { default: Home } = await import("@/pages/app/home");

    mocks.queryStates.topology = mockQuery.refreshing(topologyOverview, queryOptions());

    const root = await mountRoute("/", "/", Home);
    const text = root.textContent ?? "";

    expect(text).toContain("Refreshing");
    expect(text).toContain("Issues");
    expect(root.querySelector('[aria-label="Domain health"]')).toBeNull();
    expect(text).toContain("Broker vitals");
    expect(text).toContain("Queue");
  });
});
