import { afterEach, describe, expect, it, vi } from "vite-plus/test";

vi.mock("@/adapters", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/adapters")>();

  return {
    ...original,
    // Request needs an absolute URL outside a browser; everything else is the app's client.
    apiv1: original.createApiClient({ ...original.clientOptions, baseUrl: "http://broker.test" }),
  };
});

const message = "Route family is not provisioned";
const ref = { area: "ops", realm: "default", resource: "primary" };
const scope = { ...ref, routeFamily: 1 };

// The first read of each detail page.
const reads: [string, () => Promise<unknown>][] = [
  ["kv", async () => (await import("@/features/kv/kv-service")).kvService.getResource(ref)],
  [
    "lease",
    async () => (await import("@/features/lease/lease-service")).leaseService.searchRows(scope),
  ],
  [
    "notice",
    async () =>
      (await import("@/features/notice/notice-service")).noticeService.searchResourceRows(scope),
  ],
  [
    "queue",
    async () =>
      (await import("@/features/queue/queue-resource-service")).queueResourceService.getResource(
        ref,
      ),
  ],
  [
    "rpc",
    async () =>
      (await import("@/features/rpc/rpc-service")).rpcService.getResourceOperations(
        ref.realm,
        ref.area,
        ref.resource,
      ),
  ],
  [
    "schedule",
    async () =>
      (await import("@/features/schedule/schedule-service")).scheduleService.getScheduleResource(
        scope,
      ),
  ],
  [
    "stream",
    async () =>
      (await import("@/features/stream/stream-service")).streamService.getResourceDetail(scope),
  ],
];

describe("detail pages of a missing Route Family", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each(reads)("shows the broker's message on the %s detail page", async (_domain, read) => {
    // Arrange
    vi.stubGlobal("fetch", () =>
      Promise.resolve(
        new Response(JSON.stringify({ error: message }), {
          status: 404,
          headers: { "content-type": "application/json" },
        }),
      ),
    );

    // Act
    const failure = await read().then(
      () => "loaded",
      (error: Readonly<Error>) => error.message,
    );

    // Assert
    expect(failure).toBe(message);
  });
});
