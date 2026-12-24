import { afterEach, describe, expect, it, vi } from "vite-plus/test";

const searchAdminState = vi.hoisted(() =>
  vi.fn<(request: Readonly<{ query: string; cursor?: string }>) => Promise<{ results: never[] }>>(),
);
vi.mock("@/features/search/search-service", () => ({
  searchService: { searchAdminState },
}));

import { runAdminSearch } from "@/features/search/search-query";
import { AppApiError } from "@/shared/errors/api";

describe("search while typing", () => {
  afterEach(() => {
    vi.useRealTimers();
    searchAdminState.mockReset();
  });

  it("asks only after a pause, and not at all when the next key replaces it", async () => {
    // Arrange
    vi.useFakeTimers();
    searchAdminState.mockResolvedValue({ results: [] });
    const replaced = new AbortController();
    const first = runAdminSearch({ delayMs: 250, query: "o" }, replaced.signal).catch(() => null);
    await vi.advanceTimersByTimeAsync(100);

    // Act
    replaced.abort();
    const second = runAdminSearch({ delayMs: 250, query: "or" }, new AbortController().signal);
    await vi.advanceTimersByTimeAsync(250);
    await Promise.all([first, second]);

    // Assert
    expect(searchAdminState.mock.calls.map(([request]) => request.query)).toEqual(["or"]);
  });

  it("starts from the first page when the cursor in the address is refused", async () => {
    // Arrange
    searchAdminState
      .mockRejectedValueOnce(new AppApiError("Invalid search cursor", 400, "badRequest"))
      .mockResolvedValue({ results: [] });

    // Act
    await runAdminSearch({ cursor: "other-family", query: "or" }, new AbortController().signal);

    // Assert
    expect(searchAdminState.mock.calls.map(([request]) => request.cursor)).toEqual([
      "other-family",
      undefined,
    ]);
  });
});
