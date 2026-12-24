import { afterEach, describe, expect, it, vi } from "vite-plus/test";

vi.mock("@/adapters", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/adapters")>();

  return {
    ...original,
    // Request needs an absolute URL outside a browser; everything else is the app's client.
    apiv1: original.createApiClient({ ...original.clientOptions, baseUrl: "http://broker.test" }),
  };
});

const resourceRef = { area: "ops", realm: "default", resource: "primary" };

function answer(status: number, error: string) {
  return new Response(JSON.stringify({ error }), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function stubBroker(respond: () => Response) {
  const broker = vi.fn((_request: Pick<Request, "url">) => Promise.resolve().then(respond));
  vi.stubGlobal("fetch", broker);
  return broker;
}

async function purge() {
  const { queueService } = await import("@/features/queue/queue-service");
  return queueService.purgeDeadLetter(resourceRef, 7, 1);
}

describe("admin client answers", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("accepts the guidance of a broker that knows of no problem", async () => {
    // Arrange
    const healthyAnswer = {
      incident_summary: {
        status: "healthy",
        title: "Broker is healthy",
        likely_bottleneck: null,
        severity: "informational",
        confidence: 0.92,
        explanation: "No active bottleneck is visible.",
        recommended_next_query: null,
        suggested_next_queries: [],
      },
      top_bottleneck: null,
      last_significant_transition_at: null,
      hotspots: [],
    };
    stubBroker(() => Response.json(healthyAnswer));
    const { apiv1 } = await import("@/adapters");

    // Act
    const response = await apiv1.getGlobalTroubleshootingGuidance({});

    // Assert
    expect(response.ok).toBe(true);
  });

  it("reports a search answer without its domain list as an error", async () => {
    // Arrange
    const oldAnswer = { query: "a", limit: 1, total: 0, truncated: false, results: [] };
    stubBroker(() => Response.json(oldAnswer));
    const { searchService } = await import("@/features/search/search-service");

    // Act
    const failure = searchService.searchAdminState({ query: "a" });

    // Assert
    await expect(failure).rejects.toThrow("Unable to search admin state");
  });
});

describe("admin client retries", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each([
    [500, "Queue dead-letter outcome is unknown"],
    [503, "Queue dead-letter outcome is unknown: the change may still happen"],
    [503, "Queue dead-letter command failed; nothing changed: storage is busy"],
  ])("sends a purge answered %i once and reports '%s'", async (status, message) => {
    // Arrange
    const broker = stubBroker(() => answer(status, message));

    // Act
    const failure = await purge().then(
      () => "purged",
      (error: Readonly<Error>) => error.message,
    );

    // Assert
    expect(broker).toHaveBeenCalledTimes(1);
    if (status === 503) expect(failure).toBe(message);
    else expect(failure).toContain("outcome is unknown");
  });

  it("sends a purge that fails on the network once and calls its outcome unknown", async () => {
    // Arrange
    const broker = stubBroker(() => {
      throw new TypeError("Failed to fetch");
    });

    // Act
    const failure = await purge().then(
      () => "purged",
      (error: Readonly<Error>) => error.message,
    );

    // Assert
    expect(broker).toHaveBeenCalledTimes(1);
    expect(failure).toContain("outcome is unknown");
  });

  it("still retries a read that the broker could not answer", async () => {
    // Arrange
    const broker = stubBroker(() => answer(503, "Admin observation capacity is full"));
    const { queueService } = await import("@/features/queue/queue-service");

    // Act
    await queueService.listDeadLetters(resourceRef).catch(() => {});

    // Assert
    expect(broker).toHaveBeenCalledTimes(3);
  });
});

describe("admin client error messages", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each(["replayDeadLetter", "purgeDeadLetter"] as const)(
    "shows the broker's message when %s names a missing dead letter",
    async (change) => {
      // Arrange
      stubBroker(() => answer(404, "Not Found"));
      const { queueService } = await import("@/features/queue/queue-service");

      // Act
      const failure = await queueService[change](resourceRef, 7, 1).then(
        () => "changed",
        (error: Readonly<Error>) => error.message,
      );

      // Assert
      expect(failure).toBe("Not Found");
    },
  );

  it("shows the broker's message when sign-in is rate limited", async () => {
    // Arrange
    vi.stubGlobal("fetch", (request: Pick<Request, "url">) =>
      Promise.resolve(
        request.url.endsWith("/features")
          ? new Response(
              JSON.stringify({
                admin_auth_mode: "protected",
                admin_auth_required: true,
                admin_oidc_enabled: false,
                route_families: [],
                route_families_wildcard: false,
              }),
              { status: 200, headers: { "content-type": "application/json" } },
            )
          : answer(429, "Too many login attempts"),
      ),
    );
    const { sessionService } = await import("@/features/session/session-service");

    // Act
    const failure = await sessionService.signIn({ password: "secret", username: "root" }).then(
      () => "signed in",
      (error: Readonly<Error>) => error.message,
    );

    // Assert
    expect(failure).toBe("Too many login attempts");
  });
});
