import { describe, expect, it, vi } from "vite-plus/test";
import { state } from "@askrjs/askr";
import { click } from "@askrjs/askr/testing";
import QueueDeadLetterTable from "@/components/shared/queue-dead-letter-table";
import SessionTable from "@/components/shared/session-table";
import type { DeadLetterMessage } from "@/features/queue/queue-models";
import type { ActiveSession } from "@/features/session/session-models";
import { mountRoute } from "./page-smoke/harness";

const message = (attempts: number): DeadLetterMessage => ({
  area: "ops",
  attempts,
  deadLetteredAt: "2026-01-01T00:00:00Z",
  family: 1,
  messageId: 7,
  realm: "default",
  reason: "expired",
  resource: "primary",
});

const session = (idleSeconds: number): ActiveSession => ({
  idleSeconds,
  key: "session-1",
});

describe("table rows after a refresh", () => {
  it("hands the refreshed dead letter to the replay action", async () => {
    // Arrange
    const onReplay = vi.fn<(replayed: Readonly<DeadLetterMessage>) => void>();
    let refresh: ReturnType<typeof state<DeadLetterMessage[]>>[1] | undefined;
    const root = await mountRoute("/rows", "/rows", () => {
      const [rows, setRows] = state([message(1)]);
      refresh = setRows;
      return <QueueDeadLetterTable messages={rows()} onReplay={onReplay} />;
    });
    refresh!([message(2)]);
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });

    // Act
    click(root.querySelector('button[aria-label="Replay message 7"]')!);

    // Assert
    expect(onReplay).toHaveBeenCalledWith(expect.objectContaining({ attempts: 2 }));
  });

  it("shows the refreshed values of a session that kept its key", async () => {
    // Arrange
    let refresh: ReturnType<typeof state<ActiveSession[]>>[1] | undefined;
    const root = await mountRoute("/rows", "/rows", () => {
      const [rows, setRows] = state([session(5)]);
      refresh = setRows;
      return <SessionTable sessions={rows()} />;
    });

    // Act
    refresh!([session(42)]);
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });

    // Assert
    expect(root.textContent).toContain("42s");
  });
});
