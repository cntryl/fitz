import { expect, test } from "@playwright/test";
import { makeGlobalStatsPayload, mockAdminFeatures } from "./shell/api-fixtures";

test("keeps the last successful reading when the next stats request fails", async ({ page }) => {
  await page.clock.install();
  await mockAdminFeatures(page);
  await page.goto("/admin/1");
  const trends = page.getByRole("region", { name: "Health trends" });
  await expect(trends.getByText("1 snapshot")).toBeVisible();
  const reading = trends.getByRole("time");
  const firstRead = await reading.innerText();

  await page.route("**/api/v1/1/stats", (route) => route.fulfill({ status: 400 }));
  await page.clock.fastForward(10_000);

  await expect(page.getByText("Stale", { exact: true })).toBeVisible();
  await expect(reading).toHaveText(firstRead);
  await expect(trends.getByText("1 snapshot")).toBeVisible();
  await expect(trends.getByRole("group", { name: /over time/u })).toHaveCount(0);
});

test("tracks refreshed counts and clears chart history on a family switch", async ({ page }) => {
  await page.clock.install();
  await mockAdminFeatures(page);
  const stats = makeGlobalStatsPayload();
  let backlog = 12;
  await page.route("**/api/v1/1/stats", (route) =>
    route.fulfill({
      json: {
        ...stats,
        domains: {
          ...stats.domains,
          queue: { ...stats.domains.queue, messages_pending: backlog },
        },
      },
    }),
  );
  await page.goto("/admin/1");
  const trends = page.getByRole("region", { name: "Health trends" });
  await expect(trends.getByRole("button", { name: /Queue backlog/u })).toContainText("12");
  await expect(trends.getByText("1 snapshot")).toBeVisible();

  backlog = 27;
  await page.clock.fastForward(10_000);
  const plot = trends.getByRole("group", { name: "Queue backlog over time" });
  await expect(plot).toBeVisible();
  await expect(trends.getByRole("button", { name: /Queue backlog/u })).toContainText("27 +15");
  await expect(trends).toContainText("+15 since");
  await expect(trends).toContainText("Peak 27");
  await plot.press("ArrowRight");
  await expect(trends.getByRole("tooltip")).toContainText("12 messages");
  await plot.press("Escape");
  await trends.getByRole("button", { name: "View data" }).click();
  await expect(trends.getByRole("table").getByRole("cell")).toHaveText(["12", "27"]);
  await trends.getByRole("button", { name: "Hide data" }).click();

  await trends.getByRole("button", { name: /Pending RPCs/u }).press("Enter");
  await expect(trends.getByRole("group", { name: "Pending RPCs over time" })).toBeVisible();
  await expect(trends).toContainText("Peak 4");
  await expect(trends.getByText("2 snapshots")).toBeVisible();

  backlog = 8;
  await page.getByRole("button", { name: "Refresh overview" }).click();
  await expect(trends.getByRole("button", { name: /Queue backlog/u })).toContainText("8 -4");
  await expect(trends.getByText("3 snapshots")).toBeVisible();

  await page.getByRole("button", { name: "Route Family selector" }).click();
  await page.getByRole("menuitem", { name: "Route Family 2" }).click();
  await expect(page).toHaveURL("/admin/2");
  await expect(trends.getByText("1 snapshot")).toBeVisible();
  await expect(trends.getByRole("group", { name: /over time/u })).toHaveCount(0);
});
