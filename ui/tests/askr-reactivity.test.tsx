import { afterEach, expect, it, vi } from "vite-plus/test";
import { state } from "@askrjs/askr";
import { click, flush, mockQuery, render, submit, type } from "@askrjs/askr/testing";
import { navigate } from "@askrjs/askr/router";
import { cleanupApp } from "@askrjs/askr/boot";
import DataTable, { type DataTableColumn } from "@/components/shared/data-table";
import { leaseResourceRowsFixture } from "./page-smoke/fixtures";
import { mountRoute, pageSmokeMocks } from "./page-smoke/harness";

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

it("keeps a focused row attached to its record and uses its refreshed value", () => {
  // Arrange
  type Row = Readonly<{ id: string; value: string }>;
  const columns: DataTableColumn<Row>[] = [
    { id: "value", header: "Value", cellComponent: ({ row }) => <button>{row.value}</button> },
  ];
  const getKey = (row: Row) => row.id;
  const onRowClick = vi.fn<() => void>();
  const view = render(() => {
    const rows = state([
      { id: "a", value: "First" },
      { id: "b", value: "Second" },
    ]);
    return (
      <div>
        <button
          onClick={() => {
            rows.set(([a, b]) => [{ ...b, value: "Updated" }, a]);
          }}
        >
          Refresh
        </button>
        <DataTable
          ariaLabel="Values"
          columns={columns}
          getKey={getKey}
          rows={rows()}
          onRowClick={onRowClick}
        />
      </div>
    );
  });
  try {
    const second = view.root.querySelectorAll<HTMLButtonElement>("td button")[1];
    second.focus();

    // Act
    click(view.root.querySelector("button")!);
    click(second);

    // Assert
    expect(document.activeElement).toBe(second);
    expect(view.root.querySelector("td button")).toBe(second);
    expect(second.textContent).toBe("Updated");
    expect(onRowClick).toHaveBeenCalledWith(
      { id: "b", value: "Updated" },
      0,
      "b",
      expect.any(MouseEvent),
    );
  } finally {
    view.cleanup();
  }
});

it("updates lease expiry in place after a background tab becomes visible", async () => {
  // Arrange
  vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval"] });
  const visibility = vi.spyOn(document, "visibilityState", "get").mockReturnValue("hidden");
  const { default: LeaseResourcePage } = await import("@/pages/app/lease-resource");
  pageSmokeMocks().queryStates.leaseResourceRows = mockQuery(leaseResourceRowsFixture(2));
  const root = await mountRoute(
    "/admin/1/lease/default/ops/primary",
    "/admin/{family}/lease/{realm}/{area}/{resource}",
    LeaseResourcePage,
  );
  const remaining = root.querySelector('[data-field="remaining-ttl"]')!;
  expect(remaining.textContent).toBe("2s");

  // Act
  vi.advanceTimersByTime(3000);
  flush();
  expect(remaining.textContent).toBe("2s");
  visibility.mockReturnValue("visible");
  vi.advanceTimersByTime(1000);
  flush();

  // Assert
  expect(root.querySelector('[data-field="remaining-ttl"]')).toBe(remaining);
  expect(remaining.textContent).toBe("expired");
});

it("reserves space for stream state without starting an unrequested records read", async () => {
  // Arrange
  const { default: StreamResourcePage } = await import("@/pages/app/stream-resource");
  const { createStreamRecordsQuery } = await import("@/features/stream/stream-query");
  pageSmokeMocks().queryStates.streamResource = mockQuery.loading();

  // Act
  const root = await mountRoute(
    "/admin/7/stream/default/ops/primary",
    "/admin/{family}/stream/{realm}/{area}/{resource}",
    StreamResourcePage,
  );

  // Assert
  expect(root.textContent).toContain("Loading stream state");
  expect(root.querySelector('[aria-busy="true"] [data-slot="skeleton"]')).toBeTruthy();
  expect(root.querySelector<HTMLInputElement>("#stream-from-offset")?.disabled).toBe(false);
  expect(createStreamRecordsQuery).not.toHaveBeenCalled();
});

it("updates the stream offset field when paging on the same resource", async () => {
  // Arrange
  const { default: StreamResourcePage } = await import("@/pages/app/stream-resource");
  const root = await mountRoute(
    "/admin/7/stream/default/ops/primary?rows=1&fromOffset=75&limit=25",
    "/admin/{family}/stream/{realm}/{area}/{resource}",
    StreamResourcePage,
  );
  const offset = () => root.querySelector<HTMLInputElement>("#stream-from-offset")?.value;
  expect(offset()).toBe("75");

  // Act
  click(
    Array.from(root.querySelectorAll("a")).find((link) => link.textContent === "Previous page")!,
  );

  // Assert
  await vi.waitFor(() => {
    expect(new URLSearchParams(window.location.search).get("fromOffset")).toBe("50");
  });
  expect(offset()).toBe("50");
});

it("keeps KV edits across section changes and resets them on a new filter", async () => {
  // Arrange
  const { default: KvResourcePage } = await import("@/pages/app/kv-resource");
  const path = "/admin/7/kv/default/ops/primary";
  const root = await mountRoute(
    path + "?rows=1",
    "/admin/{family}/kv/{realm}/{area}/{resource}",
    KvResourcePage,
  );
  const prefix = () => root.querySelector<HTMLInputElement>("#kv-starts-with")!;
  type(prefix(), "draft");

  // Act
  navigate(path + "?rows=1&transactions=1", { scroll: "preserve" });
  await vi.waitFor(() => {
    expect(window.location.search).toContain("transactions=1");
  });
  expect(prefix().value).toBe("draft");
  navigate(path + "?rows=1&startsWith=applied", { scroll: "preserve" });

  // Assert
  await vi.waitFor(() => {
    expect(prefix().value).toBe("applied");
  });
});

it("clears the previous KV lookup when the family changes", async () => {
  // Arrange
  const { default: KvResourcePage } = await import("@/pages/app/kv-resource");
  const { createKvValueQuery } = await import("@/features/kv/kv-value-query");
  const root = await mountRoute(
    "/admin/7/kv/default/ops/primary",
    "/admin/{family}/kv/{realm}/{area}/{resource}",
    KvResourcePage,
  );
  const key = root.querySelector<HTMLInputElement>("#kv-exact-key")!;
  type(key, "old");
  submit(key.form!);
  expect(createKvValueQuery).toHaveBeenCalled();
  vi.mocked(createKvValueQuery).mockClear();

  // Act
  navigate("/admin/8/kv/default/ops/primary", { scroll: "preserve" });
  await vi.waitFor(() => {
    expect(window.location.pathname).toBe("/admin/8/kv/default/ops/primary");
  });

  // Assert
  expect(root.querySelector<HTMLInputElement>("#kv-exact-key")?.value).toBe("");
  expect(createKvValueQuery).not.toHaveBeenCalled();
});

it("cancels a pending schedule run when leaving its page", async () => {
  // Arrange
  const { default: ScheduleOperationPage } = await import("@/pages/app/schedule-operation");
  const { scheduleService } = await import("@/features/schedule/schedule-service");
  const run = vi
    .spyOn(scheduleService, "runScheduleNow")
    .mockImplementation(() => new Promise(() => {}));
  const root = await mountRoute(
    "/admin/7/schedule/default/ops/primary/handoff",
    "/admin/{family}/schedule/{realm}/{area}/{resource}/{operation}",
    ScheduleOperationPage,
  );
  click(root.querySelector('button[aria-label="Run now"]')!);
  const confirm = Array.from(root.querySelectorAll('[role="alertdialog"] button')).find(
    (button) => button.textContent === "Run now",
  );

  // Act
  click(confirm!);
  const [request, options] = run.mock.calls[0];
  expect(request.routeFamily).toBe("7");
  expect(confirm?.getAttribute("aria-busy")).toBe("true");
  expect(options?.signal?.aborted).toBe(false);
  cleanupApp(root);

  // Assert
  expect(options?.signal?.aborted).toBe(true);
});
