import { describe, expect, it, vi } from "vite-plus/test";
import { cleanupApp } from "@askrjs/askr/boot";
import { click, mockQuery } from "@askrjs/askr/testing";
import { mountRoute, pageSmokeMocks, queryOptions } from "./page-smoke/harness";

const mocks = pageSmokeMocks();

const deadLetter = {
  area: "ops",
  attempts: 3,
  deadLetteredAt: "2026-10-01T00:00:00Z",
  family: 1,
  messageId: 41,
  realm: "default",
  reason: "Handler failed",
  resource: "primary",
};

async function deadLetterPanel(
  list: Readonly<{ messages: readonly Readonly<typeof deadLetter>[]; truncated: boolean }>,
  refresh = vi.fn(),
) {
  const { default: Page } = await import("@/pages/app/queue-resource");
  mocks.queryStates.queueDeadLetters = mockQuery(list, { ...queryOptions(), refresh });
  const root = await mountRoute(
    "/admin/1/queue/default/ops/primary?rows=1",
    "/admin/{family}/queue/{realm}/{area}/{resource}",
    Page,
  );
  return { root, panel: root.querySelector<HTMLElement>("#queue-dead-letters-state")! };
}

function unmount() {
  cleanupApp("app");
  document.body.innerHTML = "";
}

describe("queue dead letter list", () => {
  it("says that a truncated list is incomplete", async () => {
    // Arrange
    const list = { messages: [deadLetter], truncated: true };

    // Act
    const { panel } = await deadLetterPanel(list);

    // Assert
    expect(panel.textContent).toContain("Incomplete");
    unmount();
  });

  it("does not claim that an unread list has no dead letters", async () => {
    // Arrange
    const list = { messages: [], truncated: true };

    // Act
    const { panel } = await deadLetterPanel(list);

    // Assert
    expect(panel.textContent).not.toContain("No dead letters");
    unmount();
  });

  it("loads an incomplete list again on request", async () => {
    // Arrange
    const refresh = vi.fn();
    const { panel } = await deadLetterPanel({ messages: [], truncated: true }, refresh);

    // Act
    click(
      Array.from(panel.querySelectorAll("button")).find(
        (button) => button.textContent?.trim() === "Load again",
      )!,
    );

    // Assert
    expect(refresh).toHaveBeenCalledTimes(1);
    unmount();
  });

  it("says that a complete empty list has no dead letters", async () => {
    // Arrange
    const list = { messages: [], truncated: false };

    // Act
    const { panel } = await deadLetterPanel(list);

    // Assert
    expect(panel.textContent).toContain("No dead letters");
    unmount();
  });
});
