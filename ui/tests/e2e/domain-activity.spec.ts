import { expect, test } from "@playwright/test";
import { mockAdminFeatures } from "./shell/api-fixtures";
import { familyActivity } from "../../dev/mock-api/activity";

test("compares activity windows and keeps the selected chart through refresh", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockAdminFeatures(page);
  await page.goto("/admin/1");
  const section = page.getByRole("region", { name: "Domain activity" });
  const stream = section.getByRole("row", { name: /Stream/u });
  await expect(stream).toContainText("2,640");
  await expect(stream).toContainText("4,820");
  await expect(stream).toContainText("11,990");
  await expect(section.getByRole("group", { name: "Stream activity", exact: true })).toBeVisible();
  const queue = section.getByRole("button", { name: "Queue", exact: true });
  await queue.press("Enter");
  const chart = section.getByRole("group", { name: "Queue activity", exact: true });
  await expect(chart).toBeVisible();
  await section.getByRole("button", { name: "View data" }).click();
  await expect(section.getByRole("table").last()).toContainText("744");
  await section.getByRole("button", { name: "Hide data" }).click();
  await page.getByRole("button", { name: "Refresh overview" }).click();
  await expect(queue).toHaveAttribute("aria-pressed", "true");
  await expect(chart).toBeVisible();
});

test("switches the common activity window on a phone", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await mockAdminFeatures(page);
  await page.goto("/admin/1");
  const section = page.getByRole("region", { name: "Domain activity" });
  const stream = section.getByRole("row", { name: /Stream/u });
  await expect(stream.getByText("2,640")).toBeVisible();
  await expect(stream.getByText("11,990")).toBeHidden();
  await section.getByRole("button", { name: "30 min" }).click();
  await expect(stream.getByText("11,990")).toBeVisible();
  await expect(stream.getByText("2,640")).toBeHidden();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(360);
});

test("keeps a stale activity reading until a successful retry", async ({ page }) => {
  await mockAdminFeatures(page);
  await page.goto("/admin/1");
  const section = page.getByRole("region", { name: "Domain activity" });
  await expect(section).toContainText("11,990");
  const time = await section.getByRole("time").innerText();
  await page.route("**/api/v1/1/activity", (route) => route.fulfill({ status: 503 }));
  await page.getByRole("button", { name: "Refresh overview" }).click();
  await expect(section).toContainText("Activity is stale");
  await expect(section.getByRole("time")).toHaveText(time);
  await page.route("**/api/v1/1/activity", (route) =>
    route.fulfill({ json: familyActivity(1, "idle") }),
  );
  await section.getByRole("button", { name: "Retry activity" }).click();
  await expect(section).not.toContainText("Activity is stale");
  await expect(section.getByRole("row", { name: /Stream/u })).not.toContainText("11,990");
});

test("clears old counts on a family change and shows incomplete windows as gaps", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockAdminFeatures(page);
  await page.goto("/admin/1");
  const activity = page.getByRole("region", { name: "Domain activity" });
  await activity.getByRole("button", { name: "Queue", exact: true }).click();
  const report = familyActivity(2);
  report.domains.stream = {
    coverage: "warming_up",
    buckets: [null, null, null, null, { written: 5, read: 4 }, { written: 0, read: 0 }],
  };
  await page.route("**/api/v1/2/activity", (route) => route.fulfill({ json: report }));
  await page.getByRole("button", { name: "Route Family selector" }).click();
  await page.getByRole("menuitem", { name: "Route Family 2" }).click();
  await expect(activity).toContainText("Route Family 2");
  const stream = activity.getByRole("row", { name: /Stream/u });
  await expect(stream).not.toContainText("11,990");
  await expect(stream).toContainText("Collecting history");
  await expect(stream.getByText("0", { exact: true })).toHaveCount(2);
  await expect(activity.getByRole("button", { name: "Stream", exact: true })).toHaveAttribute(
    "aria-pressed",
    "true",
  );
  await expect(activity.getByRole("group", { name: "Stream activity", exact: true })).toBeVisible();
});
