import { beforeEach, describe, expect, it, vi } from "vite-plus/test";
import { createDataRuntime } from "@askrjs/askr/data";
import { click, mockQuery } from "@askrjs/askr/testing";
import { createOperatorScopeSnapshot, OperatorScope } from "@/shared/operator-scope";
import { mountRoute, pageSmokeMocks, queryOptions } from "./page-smoke/harness";
import { systemOverview } from "./page-smoke/fixtures";

const mocks = pageSmokeMocks();
const getTroubleshooting = vi.hoisted(() => vi.fn());
const getTopology = vi.hoisted(() => vi.fn());

vi.mock("@/adapters", async (importOriginal) => {
  const adapters = await importOriginal<typeof import("@/adapters")>();
  return {
    ...adapters,
    apiv1: {
      ...adapters.apiv1,
      getGlobalTroubleshootingGuidance: getTroubleshooting,
      getMessagingTopology: getTopology,
    },
  };
});

async function mountDiagnostics(routeFamiliesWildcard: boolean) {
  const { default: DiagnosticsPage } = await import("@/pages/app/diagnostics");
  const operator = createOperatorScopeSnapshot(
    { authenticated: true, routeFamilies: ["1"], routeFamiliesWildcard, username: "ops" },
    "1",
  );

  return mountRoute(
    "/admin/1/diagnostics",
    "/admin/{family}/diagnostics",
    () => (
      <OperatorScope value={operator}>
        <DiagnosticsPage />
      </OperatorScope>
    ),
    createDataRuntime(),
  );
}

const draining = { ok: false, status: 503, data: null, error: { error: "broker is draining" } };
const incident = {
  ok: true,
  status: 200,
  data: {
    hotspots: [],
    incident_summary: {
      explanation: "RPC calls timed out in the last minute.",
      severity: "high",
      title: "Broker-wide RPC timeouts",
    },
  },
};

function lane(id: string, title: string, state: string, counters: readonly unknown[]) {
  return { id, title, state, counters, diagnostics: {} };
}

beforeEach(() => {
  getTopology.mockReset();
  getTopology.mockResolvedValue({ ok: true, status: 200, data: { lanes: [] } });
});

describe("whole broker section of diagnostics", () => {
  it("shows a lane under pressure with its reason and no quiet lane", async () => {
    // Arrange
    getTroubleshooting.mockResolvedValue({ ok: false, status: 503, data: null, error: null });
    getTopology.mockResolvedValue({
      ok: true,
      status: 200,
      data: {
        lanes: [
          lane("kv", "Key value", "pressure", [
            { key: "recent_failed_commits", label: "Failed commits, last 5 minutes", value: 3 },
          ]),
          lane("lease", "Leasing", "quiet", []),
        ],
      },
    });

    // Act
    const root = await mountDiagnostics(true);

    // Assert
    await vi.waitFor(() => {
      expect(
        root.querySelector('[aria-label="Broker lanes under pressure"]')?.textContent,
      ).toContain("Failed commits, last 5 minutes: 3");
    });
    expect(
      root.querySelector('[aria-label="Broker lanes under pressure"]')?.textContent,
    ).not.toContain("Leasing");
  });

  it("shows the broker incident summary to an operator of every family", async () => {
    // Arrange
    getTroubleshooting.mockResolvedValue(incident);

    // Act
    const root = await mountDiagnostics(true);

    // Assert
    await vi.waitFor(() => {
      expect(root.textContent).toContain("Broker-wide RPC timeouts");
    });
    expect(root.textContent).toContain("Whole broker");
  });

  it("neither shows nor requests it for an operator of some families", async () => {
    // Arrange
    getTroubleshooting.mockResolvedValue({ ok: false, status: 403, data: null, error: null });

    // Act
    const root = await mountDiagnostics(false);
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });

    // Assert
    expect(root.textContent).not.toContain("Whole broker");
    expect(getTroubleshooting).not.toHaveBeenCalled();
    expect(getTopology).not.toHaveBeenCalled();
  });

  it("says that the request failed while the rest of the page still works", async () => {
    // Arrange
    getTroubleshooting.mockResolvedValue(draining);

    // Act
    const root = await mountDiagnostics(true);

    // Assert
    await vi.waitFor(() => {
      expect(root.textContent).toContain("Unable to load the broker incident summary");
    });
    expect(root.textContent).toContain("broker is draining");
    expect(root.textContent).toContain("No broker lane is under pressure");
    expect(root.textContent).not.toContain("Unable to load broker lanes");
    expect(
      root.querySelector('table[aria-label="Infrastructure diagnostic signals"]')?.textContent,
    ).toContain("Connections");
  });

  it("names the lanes when only they could not be loaded", async () => {
    // Arrange
    getTroubleshooting.mockResolvedValue(incident);
    getTopology.mockResolvedValue(draining);

    // Act
    const root = await mountDiagnostics(true);

    // Assert
    await vi.waitFor(() => {
      expect(root.textContent).toContain("Unable to load broker lanes");
    });
    expect(root.textContent).toContain("Broker-wide RPC timeouts");
    expect(root.textContent).not.toContain("No broker lane is under pressure");
    expect(root.textContent).not.toContain("Unable to load the broker incident summary");
  });
});

describe("whole broker section of diagnostics: retry", () => {
  it("reports one failure when neither part could be loaded, and retries both", async () => {
    // Arrange
    getTroubleshooting.mockResolvedValue(draining);
    getTopology.mockResolvedValue(draining);
    const root = await mountDiagnostics(true);
    await vi.waitFor(() => {
      expect(root.textContent).toContain("Unable to load broker diagnostics");
    });
    expect(root.textContent).not.toContain("Unable to load broker lanes");
    getTroubleshooting.mockClear();
    getTopology.mockClear();

    // Act
    click([...root.querySelectorAll("button")].find((button) => button.textContent === "Retry")!);

    // Assert
    await vi.waitFor(() => {
      expect(getTopology).toHaveBeenCalled();
    });
    expect(getTroubleshooting).toHaveBeenCalled();
  });

  it("says that older lanes are shown when a refresh of the page fails", async () => {
    // Arrange
    getTroubleshooting.mockResolvedValue(incident);
    getTopology.mockResolvedValue({
      ok: true,
      status: 200,
      data: { lanes: [lane("kv", "Key value", "pressure", [])] },
    });
    const root = await mountDiagnostics(true);
    const lanes = () => root.querySelector('[aria-label="Broker lanes under pressure"]');
    await vi.waitFor(() => {
      expect(lanes()?.textContent).toContain("Key value");
    });
    getTopology.mockResolvedValue(draining);

    // Act
    click(root.querySelector('button[aria-label="Refresh diagnostics"]')!);

    // Assert
    await vi.waitFor(() => {
      expect(root.textContent).toContain("What is shown is from the last successful load.");
    });
    expect(lanes()?.textContent).toContain("Key value");
  });
});

const MISSED = { queue: "Route family 3 did not answer in time" };
const ELSEWHERE = { queue: "Route families 3, 5 did not answer in time" };

describe("diagnostics when a family did not answer", () => {
  it.each([
    ["the same families", MISSED, 1],
    ["more families", ELSEWHERE, 2],
  ])("says once what the broker section says about %s", async (_, broker, expected) => {
    // Arrange
    mocks.queryStates.system = mockQuery({ ...systemOverview, unanswered: MISSED }, queryOptions());
    getTroubleshooting.mockResolvedValue({
      ...incident,
      data: { ...incident.data, unanswered: broker },
    });

    // Act
    const root = await mountDiagnostics(true);

    // Assert
    await vi.waitFor(() => {
      expect(root.textContent).toContain("Broker-wide RPC timeouts");
    });
    expect(root.textContent?.split("May be out of date").length).toBe(expected + 1);
  });
});
