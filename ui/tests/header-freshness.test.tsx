import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { Path2D } from "@napi-rs/canvas";
import { createDataRuntime } from "@askrjs/askr/data";
import { createRouteRegistry, route, type RouteHandler } from "@askrjs/askr/router";
import { renderRoute, type RenderResult } from "@askrjs/askr/testing";
import { mockFitzResponse } from "../dev/mock-api";
import DiagnosticsPage from "@/pages/app/diagnostics";
import Home from "@/pages/app/home";
import { createOperatorScopeSnapshot, OperatorScope } from "@/shared/operator-scope";

vi.mock("@/adapters", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/adapters")>();

  return {
    ...original,
    // Request needs an absolute URL outside a browser; everything else is the app's client.
    apiv1: original.createApiClient({ ...original.clientOptions, baseUrl: "http://broker.test" }),
  };
});

let rendered: RenderResult | null = null;

/** The development mock broker, refusing the reads of the paths with these endings. */
function stubBroker(failing: readonly string[]) {
  vi.stubGlobal("Path2D", Path2D);
  vi.stubGlobal("fetch", (request: unknown) => {
    if (!(request instanceof Request)) return Promise.reject(new Error("Expected a Request"));
    const url = new URL(request.url);
    const answer = failing.some((path) => url.pathname.endsWith(path))
      ? { status: 503, headers: {}, body: JSON.stringify({ error: "draining" }) }
      : mockFitzResponse(request.method, `${url.pathname}${url.search}`);
    return Promise.resolve(
      new Response(answer?.body, {
        status: answer?.status ?? 404,
        headers: { "content-type": "application/json", ...answer?.headers },
      }),
    );
  });
}

async function mount(Page: RouteHandler) {
  document.body.innerHTML = "<main></main>";
  const operator = createOperatorScopeSnapshot(
    { authenticated: true, routeFamilies: ["1"], routeFamiliesWildcard: false, username: "ops" },
    "1",
  );
  rendered = await renderRoute({
    container: document.querySelector("main")!,
    dataRuntime: createDataRuntime(),
    registry: createRouteRegistry(() => {
      route("/admin/{family}/page", () => (
        <OperatorScope value={operator}>
          <Page />
        </OperatorScope>
      ));
    }),
    url: "/admin/1/page",
  });
}

function badges() {
  return [...document.querySelectorAll('.domain-header-title-row [role="status"]')].map(
    (badge) => badge.textContent,
  );
}

// The client sends a refused read three times before the page hears of it.
const afterRetries = { timeout: 20_000 };

describe("header freshness when a read fails", () => {
  afterEach(() => {
    rendered?.cleanup();
    rendered = null;
    document.body.innerHTML = "";
    vi.unstubAllGlobals();
  });

  it("says Partial when only one of the overview reads failed", async () => {
    // Arrange
    stubBroker(["/topology"]);

    // Act
    await mount(Home);

    // Assert
    await vi.waitFor(() => {
      expect(badges()).toEqual(["Partial"]);
    }, afterRetries);
  });

  it.each([
    ["overview", Home],
    ["diagnostics", DiagnosticsPage],
  ])("says Unavailable, not Stale, when the %s page never had data", async (_, Page) => {
    // Arrange
    stubBroker(["/stats", "/metrics", "/topology"]);

    // Act
    await mount(Page);

    // Assert
    await vi.waitFor(() => {
      expect(badges()).toEqual(["Unavailable"]);
    }, afterRetries);
  });
});
