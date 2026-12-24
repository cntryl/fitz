import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { mapStructuredMetrics } from "@/features/metrics/metrics-mappers";
import { queueService } from "@/features/queue/queue-service";
import { queueResourceService } from "@/features/queue/queue-resource-service";
import { resourceService } from "@/features/resource/resource-service";

const mocks = vi.hoisted(() => ({
  apiv1: {
    listQueueRealms: vi.fn(),
    listQueueInflightEntries: vi.fn(),
    listRpcRealms: vi.fn(),
  },
}));

vi.mock("@/adapters", () => ({
  apiParams: (params: unknown) => ({ params }),
  apiParamsQuery: (params: unknown, query: unknown) => ({ params, query }),
  apiv1: mocks.apiv1,
}));

const unanswered = { queue: "Route families 3 did not answer in time" };
const resourceRef = { realm: "acme", area: "jobs", resource: "orders" };

function answer(data: object) {
  return { ok: true, status: 200, data };
}

describe("the families that did not answer", () => {
  afterEach(() => {
    vi.clearAllMocks();
  });

  it("stay with a page of queue realms", async () => {
    // Arrange
    mocks.apiv1.listQueueRealms.mockResolvedValue(answer({ realms: [], unanswered }));

    // Act
    const page = await queueService.listInventory();

    // Assert
    expect(page.unanswered).toEqual(unanswered);
  });

  it("stay with a page of RPC realms", async () => {
    // Arrange
    mocks.apiv1.listRpcRealms.mockResolvedValue(answer({ realms: [], unanswered }));

    // Act
    const page = await resourceService.getResourceInventory("rpc");

    // Assert
    expect(page.unanswered).toEqual(unanswered);
  });

  it("stay with the messages in flight", async () => {
    // Arrange
    mocks.apiv1.listQueueInflightEntries.mockResolvedValue(answer({ inflight: [], unanswered }));

    // Act
    const list = await queueResourceService.getInflight(resourceRef);

    // Assert
    expect(list).toEqual({ messages: [], unanswered });
  });

  it("stay with the structured metrics", () => {
    // Arrange
    const response = { scope: "family" as const, generated_at: 0, samples: [], unanswered };

    // Act
    const overview = mapStructuredMetrics(response);

    // Assert
    expect(overview.unanswered).toEqual(unanswered);
  });
});
