import { expect, test, type Locator } from "@playwright/test";
import { inSequence } from "../sequence";
import { mockMetricsApi, structuredMetricsPayload } from "./shell/api-fixtures";
import { mockResourceDetailApis } from "./shell/resource-mocks";

test.use({ viewport: { width: 360, height: 800 } });

async function expectChartData(
  chart: Readonly<Locator>,
  rows: readonly (readonly [string, number])[],
) {
  const table = chart.getByRole("table");
  const show = chart.getByRole("button", { name: "View data" });
  const hide = chart.getByRole("button", { name: "Hide data" });
  await expect(table).toHaveCount(0);
  await expect(show).toHaveAttribute("aria-expanded", "false");
  await expect(show).not.toHaveAttribute("aria-controls");

  await show.press("Enter");
  await expect(table).toBeVisible();
  await expect(hide).toHaveAttribute("aria-expanded", "true");
  const panelId = await hide.getAttribute("aria-controls");
  expect(panelId).toBeTruthy();
  await expect(table.locator("..")).toHaveAttribute("id", panelId!);
  await expect(table.getByRole("columnheader")).toHaveText(["label", "count"]);
  await expect(table.getByRole("rowheader")).toHaveText(rows.map(([label]) => label));
  await inSequence(rows, async ([label, count]) => {
    const header = chart.page().getByRole("rowheader", { name: label, exact: true });
    const row = table.getByRole("row").filter({ has: header });
    await expect(row.getByRole("cell").first()).toHaveText(String(count));
  });

  const fit = await chart.evaluate((region) => ({
    chartFits: region.scrollWidth <= region.clientWidth,
    pageFits: document.documentElement.scrollWidth <= document.documentElement.clientWidth,
  }));
  expect(fit).toEqual({ chartFits: true, pageFits: true });
  await hide.press("Enter");
  await expect(table).toHaveCount(0);
  await expect(show).toHaveAttribute("aria-expanded", "false");
  await expect(show).not.toHaveAttribute("aria-controls");
}

test("queue chart keeps measured zeroes and omits unreported gauges", async ({ page }) => {
  await mockMetricsApi(page, {
    ...structuredMetricsPayload,
    samples: [
      {
        name: "fitz_queue_messages_pending",
        kind: "gauge",
        help: "Pending queue messages",
        labels: { family: "1" },
        value: 17,
      },
      {
        name: "fitz_queue_inflight_active",
        kind: "gauge",
        help: "Active queue deliveries",
        labels: { family: "1" },
        value: 0,
      },
    ],
  });
  await page.goto("/admin/1/metrics");
  const chart = page.getByRole("region", { name: "Queue messages" });
  const plot = chart.getByRole("group", { name: "Queue messages" });
  await plot.press("ArrowRight");
  await expect(chart.getByRole("tooltip")).toHaveText("Pending · 17 messages");
  await plot.press("ArrowRight");
  await expect(chart.getByRole("tooltip")).toHaveText("In flight · 0 messages");
  await plot.press("Escape");
  await expect(chart.getByRole("tooltip")).toBeHidden();
  await expectChartData(chart, [
    ["Pending", 17],
    ["In flight", 0],
  ]);
});

test("RPC operation chart shows the worker count in each latency range", async ({ page }) => {
  await mockResourceDetailApis(page, "rpc", { realm: "default", area: "ops", resource: "primary" });
  await page.goto("/admin/1/rpc/default/ops/primary/GetStatus");
  await page.getByText("Worker averages and handled counts", { exact: true }).press("Enter");
  const chart = page.getByRole("region", { name: "Workers by average latency" });
  await expectChartData(chart, [
    ["Under 5 ms", 1],
    ["5 to <25 ms", 1],
    ["25 to <100 ms", 0],
    ["100 ms and over", 0],
  ]);
});
