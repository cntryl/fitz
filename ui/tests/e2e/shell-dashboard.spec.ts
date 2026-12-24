import { expect, test } from "@playwright/test";
import {
  mockAdminFeatures,
  mockDomainOverviewApis,
  topologyApiPayload,
} from "./shell/api-fixtures";
import { openDashboard } from "./shell/chrome";
import { inSequence } from "../sequence";

test("uses mobile below 48rem and desktop at 48rem", async ({ page }) => {
  await page.setViewportSize({ width: 767, height: 900 });
  await openDashboard(page);

  const primaryNav = page.getByRole("navigation", { name: "Primary navigation" });
  await expect(primaryNav.getByRole("button", { name: /Menu|Navigation/u })).toBeVisible();

  await page.setViewportSize({ width: 768, height: 900 });
  await expect(primaryNav.getByRole("link", { name: "Overview" })).toBeVisible();
  await expect(primaryNav.getByRole("button", { name: /Menu|Navigation/u })).toBeHidden();
});

test("keeps route-family actions as native keyboard links", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockAdminFeatures(page);
  await page.goto("/admin");

  const openWorkspace = page.getByRole("link", {
    name: "Open workspace for Route Family 1",
  });

  await expect(openWorkspace).toHaveAttribute("href", "/admin/1");
  await expect(openWorkspace).not.toHaveAttribute("role", "button");
  await openWorkspace.focus();
  await expect(openWorkspace).toBeFocused();
  await openWorkspace.press("Enter");
  await expect(page).toHaveURL(/\/admin\/1$/u);
});

test("lists every provisioned route family and opens a valid idle family", async ({ page }) => {
  await mockAdminFeatures(page);
  await page.goto("/admin");

  await inSequence(["1", "2", "3", "4", "5"], async (family) => {
    await expect(
      page.getByRole("link", { name: `Open workspace for Route Family ${family}` }),
    ).toBeVisible();
  });

  await page.getByRole("link", { name: "Open workspace for Route Family 5" }).click();
  await expect(page).toHaveURL(/\/admin\/5$/u);
  await expect(page.getByRole("navigation", { name: "Primary navigation" })).toBeVisible();
});

test("renders unavailable base and nested route families as SPA 404 pages", async ({ page }) => {
  await mockAdminFeatures(page);

  await inSequence(["/admin/6", "/admin/6/queue"], async (path) => {
    await page.goto(path);

    await expect(page.getByRole("heading", { name: "Route Family not found" })).toBeVisible();
    await expect(page.getByText(/404/u)).toBeVisible();
    await expect(page.getByRole("link", { name: "Back to Route Families" })).toHaveAttribute(
      "href",
      "/admin",
    );
    await expect(page.getByRole("navigation", { name: "Primary navigation" })).toHaveCount(0);
  });
});

test("shows dashboard refresh while the topology request is pending", async ({
  page,
}, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });

  let releaseRefresh!: () => void;
  const holdRefresh = new Promise<void>((resolve) => {
    releaseRefresh = resolve;
  });
  let topologyRequests = 0;

  await mockAdminFeatures(page);
  await page.route("**/api/v1/*/topology", async (route) => {
    topologyRequests += 1;

    if (topologyRequests > 1) {
      await holdRefresh;
    }

    await route.fulfill({
      json: topologyApiPayload,
    });
  });

  await openDashboard(page, "light", false);
  await expect(page.getByRole("heading", { name: "Issues" })).toBeVisible();

  const refreshing = page.locator('[data-slot="badge"]').filter({ hasText: "Refreshing" });
  try {
    await Promise.all([
      page.waitForRequest("**/api/v1/1/topology"),
      page.getByRole("button", { name: "Refresh overview" }).click(),
    ]);
    await expect(refreshing).toBeVisible();
    await expect(page.getByRole("heading", { name: "Issues" })).toBeVisible();
    await expect(page.locator('main [data-slot="skeleton"]')).toHaveCount(0);

    await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath("dashboard-refreshing.png"),
      animations: "disabled",
    });
  } finally {
    releaseRefresh();
  }

  await expect(refreshing).toBeHidden();
});

test("keeps focus on the same queue issue when polling changes its rank", async ({ page }) => {
  await page.clock.install();
  await mockAdminFeatures(page);
  let resources = ["billing", "events", "orders"];
  await page.route("**/api/v1/1/topology", (route) => {
    const topology = structuredClone(topologyApiPayload);
    topology.diagnostics.hotspots = resources.map((resource, index) =>
      Object.assign({}, topologyApiPayload.diagnostics.hotspots[0], {
        resource,
        current_stage: "dead_letter_pressure",
        likely_bottleneck: "dead-letter pressure",
        dead_letters: resources.length - index,
        severity: "high",
      }),
    );
    return route.fulfill({ json: topology });
  });
  await page.goto("/admin/1");
  const queues = page
    .getByRole("region", { name: "Actionable issues" })
    .getByRole("listitem")
    .filter({ hasText: "Dead-letter pressure" });
  const orders = queues.filter({ hasText: "orders" }).getByRole("link");
  await expect(queues.last()).toContainText("orders");
  await orders.focus();

  resources = ["orders", "billing", "events"];
  await page.clock.fastForward(10_000);

  await expect(queues.first()).toContainText("orders");
  await expect(orders).toBeFocused();
});

test("captures desktop domain navigation", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await openDashboard(page);
  const primaryNav = page.getByRole("navigation", { name: "Primary navigation" });

  await expect(primaryNav.getByRole("link", { name: "Stream" })).toBeVisible();
  await expect(primaryNav.getByRole("link", { name: "KV" })).toBeVisible();
  await expect(primaryNav.getByRole("link", { name: "Schedule" })).toBeVisible();
  await expect(primaryNav.getByRole("link", { name: "Queue" })).toBeVisible();
  await expect(primaryNav.getByRole("link", { name: "Lease" })).toBeVisible();
  await expect(primaryNav.getByRole("link", { name: "Notice" })).toBeVisible();
  await expect(primaryNav.getByRole("link", { name: "RPC" })).toBeVisible();
  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("domains-navigation-desktop.png"),
    animations: "disabled",
  });

  await mockDomainOverviewApis(page);
  await primaryNav.getByRole("link", { name: "Queue" }).click();
  await expect(page).toHaveURL(/\/admin\/1\/queue$/u);
  await expect(page.locator("main#main-content")).toHaveCount(1);
});

test("applies the default Askr theme in explicit and system color modes", async ({ page }) => {
  // Arrange
  const palette = () =>
    page.evaluate(() => ({
      background: getComputedStyle(document.body).backgroundColor,
      text: getComputedStyle(document.body).color,
    }));
  await page.emulateMedia({ colorScheme: "light" });
  await page.setViewportSize({ width: 1440, height: 900 });
  await openDashboard(page);
  const toggle = page.getByRole("button", { name: "Toggle color theme" });

  // Act
  const systemLight = await palette();
  await toggle.click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  const explicitDark = await palette();
  await toggle.click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  await page.emulateMedia({ colorScheme: "dark" });
  const explicitLight = await palette();
  await page.evaluate(() => {
    localStorage.removeItem("fitz-admin-theme");
  });
  await page.reload();
  await expect(page.getByRole("heading", { name: "Fitz status", exact: true })).toBeVisible();
  const systemDark = await palette();

  // Assert
  expect(systemLight).toEqual({ background: "oklch(1 0 0)", text: "oklch(0.145 0 0)" });
  expect(explicitDark).toEqual({ background: "oklch(0.145 0 0)", text: "oklch(0.985 0 0)" });
  expect(explicitLight).toEqual(systemLight);
  expect(systemDark).toEqual(explicitDark);
});
