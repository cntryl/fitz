import type { ReadonlyPage } from "../readonly";
import { expect, test } from "@playwright/test";
import {
  applyLeaseOverride,
  domainOverviewPages,
  mockDomainOverviewApis,
  scenarioNow,
} from "./shell/api-fixtures";
import {
  mockQueueResourceApis,
  mockResourceDetailApis,
  mockScheduleResourceApis,
} from "./shell/resource-mocks";

const primaryInventoryHeaders: Record<string, string> = {
  kv: "Records",
  lease: "Waiters",
  notice: "Observed subscribers",
  rpc: "Pending",
  schedule: "Pending claims",
  stream: "Committed",
  queue: "Ready",
};

async function expectInventoryEvidence(page: ReadonlyPage, domain: string, mobile: boolean) {
  const primaryHeader = primaryInventoryHeaders[domain];
  const table = page.locator(".domain-resource-data-table").first();
  await expect(table.getByRole("columnheader", { name: primaryHeader })).toBeVisible();
  await table.getByRole("button", { name: `Sort by ${primaryHeader}, not sorted` }).click();
  await expect(
    table.getByRole("button", { name: `Sort by ${primaryHeader}, descending` }),
  ).toBeVisible();
  await expect(page.locator(".domain-summary-strip")).toHaveCount(0);
  expect(await table.evaluate((node) => node.scrollWidth <= node.clientWidth)).toBe(true);
  if (!mobile) return;
  await expect(page.locator(".domain-row-detail").first()).toBeVisible();
}

test("captures a domain inventory page", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page);
  await page.goto("/admin/1/queue");

  await expect(page.locator("main#main-content")).toHaveCount(1);
  await expect(page.locator(".page-frame-sidebar")).toHaveCount(0);
  await expect(page.getByRole("heading", { name: /Queue inventory/u })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Realms" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Realms" })).toBeVisible();
  // Every drilldown tier names its rows with the fully-qualified Fitz route.
  await expect(page.getByRole("link", { name: "queue://default" })).toHaveAttribute(
    "href",
    "/admin/1/queue/default",
  );
  await expect(page.getByRole("columnheader", { name: "Areas" })).toHaveCount(0);
  await expect(page.getByRole("columnheader", { name: /Dead-lettered/u })).toHaveCount(0);
  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("queue-inventory.png"),
    animations: "disabled",
  });
});

test("retries a failed KV inventory load and refreshes its record counts", async ({ page }) => {
  await mockDomainOverviewApis(page);
  let records: number | null = null;
  await page.route("**/api/v1/1/kv/inventory**", (route) => {
    if (records === null) return route.fulfill({ status: 503 });
    return route.fulfill({
      json: {
        entries: [{ resource: "orders", estimated_record_count: records }],
        next_after: null,
      },
    });
  });
  await page.goto("/admin/1/kv/default/ops");
  const retry = page.getByRole("button", { name: "Retry" });
  await expect(retry).toBeVisible();

  records = 12;
  await retry.click();
  const orders = page.getByRole("row").filter({ hasText: "orders" });
  await expect(orders).toContainText("12");

  records = 25;
  await page.getByRole("button", { name: "Refresh KV" }).click();
  await expect(orders).toContainText("25");
});

test("omits comparison controls from queue resource inspection", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  const queueScope = {
    area: "payments",
    routeFamily: 2,
    realm: "acme",
    resource: "orders",
  };
  await mockQueueResourceApis(page, queueScope);
  await page.goto("/admin/2/queue/acme/payments/orders");
  await expect(page.getByRole("table", { name: "Dead-letter queue messages" })).toHaveCount(0);
  await page.getByRole("link", { name: "Inspect messages" }).click();

  await expect(page.getByRole("heading", { level: 1, name: "orders" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Compare scopes" })).toHaveCount(0);
  await expect(page.locator("#compare-realm, #compare-family")).toHaveCount(0);
  await expect(page.getByRole("heading", { level: 2, name: "Dead letters" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Dead-letter queue messages" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Inflight queue messages" })).toBeVisible();
  await expect(page.getByRole("list", { name: "Queue resource timeline" })).toHaveCount(0);
  await page.getByRole("link", { name: "Inspect transitions" }).click();
  const timeline = page.getByRole("list", { name: "Queue resource timeline" });
  await expect(timeline).toBeVisible();
  await expect(timeline.getByRole("listitem")).toHaveCount(1);
  await expect(page.locator("#queue-timeline table")).toHaveCount(0);
  // Revealing transitions keeps the messages the operator already loaded.
  await expect(page.getByRole("table", { name: "Dead-letter queue messages" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Inflight queue messages" })).toBeVisible();
});

test("keeps queue transitions when inspecting messages afterwards", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  const queueScope = { area: "payments", routeFamily: 2, realm: "acme", resource: "orders" };
  await mockQueueResourceApis(page, queueScope);
  await page.goto("/admin/2/queue/acme/payments/orders");

  await page.getByRole("link", { name: "Inspect transitions" }).click();
  const timeline = page.getByRole("list", { name: "Queue resource timeline" });
  await expect(timeline).toBeVisible();
  await page.getByRole("link", { name: "Inspect messages" }).click();

  await expect(page.getByRole("table", { name: "Dead-letter queue messages" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Inflight queue messages" })).toBeVisible();
  await expect(timeline).toBeVisible();
});

test("keeps KV row paging when inspecting active transactions", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockResourceDetailApis(page, "kv", {
    area: "default",
    realm: "default",
    resource: "primary",
  });
  await page.goto("/admin/1/kv/default/default/primary?rows=1&startsWith=user%3A&limit=25");
  await expect(page.getByRole("table", { name: "Committed KV rows" })).toBeVisible();

  await page.getByRole("link", { name: "Inspect active transactions" }).click();

  await expect(page.getByRole("heading", { name: "Active transactions" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Committed KV rows" })).toBeVisible();
  const query = new URL(page.url()).searchParams;
  expect(query.get("startsWith")).toBe("user:");
  expect(query.get("limit")).toBe("25");
  expect(query.get("transactions")).toBe("1");
});

test("captures lease overview empty state", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page, {
    lease: applyLeaseOverride({ realms: [] }),
  });

  await page.goto("/admin/1/lease");
  await expect(page.getByRole("heading", { name: /Lease inventory/u })).toBeVisible();
  await expect(page.getByText("No lease resources are currently visible.")).toBeVisible();

  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("lease-empty-desktop.png"),
    animations: "disabled",
  });
});

test("navigates lease scope drill-down links and shows ownership countdown updates", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await page.clock.install({ time: new Date(scenarioNow) });
  const leaseScope = {
    area: "default",
    realm: "default",
    resource: "primary",
  };

  await mockDomainOverviewApis(page);
  await mockResourceDetailApis(page, "lease", leaseScope);

  await page.goto("/admin/1/lease");
  await page.locator('a[href="/admin/1/lease/default"]').click();
  await expect(page).toHaveURL("/admin/1/lease/default");
  await page.locator('a[href="/admin/1/lease/default/default"]').click();
  await expect(page).toHaveURL("/admin/1/lease/default/default");
  await page.locator('a[href="/admin/1/lease/default/default/primary"]').click();
  await expect(page).toHaveURL("/admin/1/lease/default/default/primary");
  await expect(page.getByRole("heading", { level: 1, name: "primary", exact: true })).toBeVisible();
  await expect(page.getByRole("link", { name: "Back to area" })).toHaveCount(0);
  await expect(page.getByRole("navigation", { name: "Resource hierarchy" })).toContainText(
    "primary",
  );

  const ownershipDetails = page.locator(
    '[aria-labelledby="lease-ownership-rows"] [data-slot="table"]',
  );
  await expect(ownershipDetails).toBeVisible();
  const remainingCell = ownershipDetails.locator("[data-field='remaining-ttl']");
  await page.clock.pauseAt(new Date(scenarioNow + 60_000));
  await page.clock.fastForward(1000);
  await expect(remainingCell).toHaveText("59s");

  await page.clock.fastForward(1000);
  await expect(remainingCell).toHaveText("58s");
});

test("navigates notice scope drill-down links to operation detail", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 1200 });

  await mockDomainOverviewApis(page);

  await page.goto("/admin/1/notice");
  await page.locator('a[href="/admin/1/notice/default"]').click();
  await page.locator('a[href="/admin/1/notice/default/default"]').click();
  await page.locator('a[href="/admin/1/notice/default/default/primary"]').click();
  await expect(page).toHaveURL("/admin/1/notice/default/default/primary");
  await expect(page.getByRole("heading", { level: 1, name: "primary" })).toBeVisible();
  const operations = page.getByRole("table", { name: "Observed subscription patterns" });
  await expect(operations).toBeVisible();
  await expect(operations.getByRole("row")).toHaveCount(3);
  await expect(page.getByRole("columnheader", { name: /Observed subscribers/u })).toBeVisible();
  await page.locator('a[href="/admin/1/notice/default/default/primary/GetStatus"]').click();
  await expect(page).toHaveURL("/admin/1/notice/default/default/primary/GetStatus");
  await expect(page.getByRole("heading", { level: 1, name: "GetStatus" })).toBeVisible();
  await expect(page.getByRole("heading", { level: 2, name: "Delivery evidence" })).toBeVisible();
  const deliveries = page.getByRole("list", { name: "Delivery evidence" });
  await expect(deliveries.getByRole("listitem")).toHaveCount(1);
  await expect(deliveries).toContainText("session-1");
  await expect(deliveries).toContainText("Subscription: 11");
  await expect(page.locator("#notice-delivery-evidence table")).toHaveCount(0);
  await expect(page.getByRole("navigation", { name: "Resource hierarchy" })).toContainText(
    "primary",
  );
});

test("renders notice delivery evidence as semantic list items", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page);
  await page.goto("/admin/1/notice/acme/payments/orders/RefreshProjection");

  await expect(page.getByRole("heading", { level: 1, name: "RefreshProjection" })).toBeVisible();
  await expect(page.getByRole("heading", { level: 2, name: "Delivery evidence" })).toBeVisible();

  const deliveries = page.getByRole("list", { name: "Delivery evidence" });
  await expect(deliveries.getByRole("listitem")).toHaveCount(1);
  await expect(deliveries).toContainText("session-1");
  await expect(deliveries).toContainText("Subscription: 11");
  await expect(deliveries.getByLabel("Status: open")).toBeVisible();
  await expect(page.locator("#notice-delivery-evidence table")).toHaveCount(0);
});

test("navigates schedule scope drill-down links to resource detail", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  const scheduleScope = {
    area: "default",
    realm: "default",
    resource: "primary",
  };

  await mockDomainOverviewApis(page);
  await mockScheduleResourceApis(page, scheduleScope);

  await page.goto("/admin/1/schedule");
  await expect(page.getByRole("heading", { name: /Schedule inventory/u })).toBeVisible();
  await page.locator('a[href="/admin/1/schedule/default"]').click();
  await page.locator('a[href="/admin/1/schedule/default/default"]').click();
  // Upper tiers summarize counts; timing belongs to individual schedules.
  await expect(page.getByRole("columnheader", { name: /Pending claims/u })).toBeVisible();
  await expect(page.getByRole("columnheader", { name: /next run/iu })).toHaveCount(0);
  await page.locator('a[href="/admin/1/schedule/default/default/primary"]').click();
  await expect(page).toHaveURL("/admin/1/schedule/default/default/primary");
  await expect(page.getByRole("heading", { level: 1, name: "primary" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Individual schedules" })).toBeVisible();
  const schedules = page.getByRole("table", { name: "Individual schedules" });
  await expect(schedules).toBeVisible();
  await expect(schedules.getByRole("row")).toHaveCount(3);
  await expect(page.getByRole("columnheader", { name: /next run/iu })).toBeVisible();
  await expect(page.getByRole("columnheader", { name: /Pending/u })).toBeVisible();
  // Single-schedule detail and the run action stay on the operation tier.
  await expect(page.getByRole("heading", { name: "Schedule timing" })).not.toBeVisible();
  await expect(page.getByRole("button", { name: "Run now" })).not.toBeVisible();

  await page.locator('a[href="/admin/1/schedule/default/default/primary/handoff"]').click();
  await expect(page).toHaveURL("/admin/1/schedule/default/default/primary/handoff");
  await expect(page.getByRole("heading", { level: 1, name: "handoff" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Schedule timing" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Pending and missed handoffs" })).toBeVisible();
});

test("captures kv overview empty state", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page, {
    kv: {
      realms: [],
      stats: {
        commits_failed_total: 0,
        invalid_transaction_rejects_total: 0,
        operations_per_second: 0,
        transactions_active: 0,
      },
    },
  });

  await page.goto("/admin/1/kv");
  await expect(page.getByRole("heading", { name: /KV tables/u })).toBeVisible();
  await expect(page.getByText("No KV tables are currently visible.")).toBeVisible();

  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("kv-empty-desktop.png"),
    animations: "disabled",
  });
});

test("captures notice overview empty state", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page, {
    notice: {
      realms: [],
      stats: {
        delivery_drops_total: 0,
        publishes_per_second: 0,
        routes_active: 0,
        wildcard_limit_rejects_total: 0,
        subscriptions_active: 0,
        max_route_subscribers: 0,
      },
    },
  });

  await page.goto("/admin/1/notice");
  await expect(page.getByRole("heading", { name: /Notice inventory/u })).toBeVisible();
  await expect(page.getByText("No notice resources are currently visible.")).toBeVisible();

  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("notice-empty-desktop.png"),
    animations: "disabled",
  });
});

test("captures stream overview empty state", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page, {
    stream: {
      realms: [],
      stats: {
        events_total: 0,
        operations_per_second: 0,
        streams_active: 0,
        subscriptions_active: 0,
        watermark_lag_buckets: {
          caught_up: 0,
          over_100: 0,
          under_10: 0,
          under_100: 0,
        },
      },
    },
  });

  await page.goto("/admin/1/stream");
  await expect(page.getByRole("heading", { name: /Stream inventory/u })).toBeVisible();
  await expect(page.getByText("No stream resources are currently visible.")).toBeVisible();

  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("stream-empty-desktop.png"),
    animations: "disabled",
  });
});

test("loads Stream inventory only for the scope opened by the operator", async ({ page }) => {
  await mockDomainOverviewApis(page);
  const requests: string[] = [];
  page.on("request", (request) => {
    const url = new URL(request.url());
    if (url.pathname.startsWith("/api/v1/1/stream/")) {
      requests.push(url.pathname + url.search);
    }
  });

  await page.goto("/admin/1/stream");
  await expect(page.getByRole("link", { name: "stream://default" })).toBeVisible();
  expect(requests).toEqual(["/api/v1/1/stream/inventory"]);

  await page.getByRole("link", { name: "stream://default" }).click();
  await expect(page.getByRole("link", { name: "stream://default/default" })).toBeVisible();
  expect(requests[1]).toBe("/api/v1/1/stream/inventory?realm=default");

  await page.getByRole("link", { name: "stream://default/default" }).click();
  await expect(page.getByRole("link", { name: "stream://default/default/primary" })).toBeVisible();
  expect(requests).toHaveLength(3);
  expect(Object.fromEntries(new URL(requests[2], "http://localhost").searchParams)).toEqual({
    realm: "default",
    area: "default",
  });
  await page.getByRole("button", { name: "Next page" }).click();
  await expect(page.getByRole("button", { name: "First page" })).toBeVisible();
  expect(requests).toHaveLength(4);
  expect(new URL(requests[3], "http://localhost").searchParams.get("after")).toBe("primary");

  await mockResourceDetailApis(page, "stream", {
    realm: "default",
    area: "default",
    resource: "primary",
  });
  await page.getByLabel("Exact stream name").fill("primary");
  await page.getByRole("button", { name: "Open stream" }).click();
  await expect(page.getByRole("heading", { name: "Stream state" })).toBeVisible();
  expect(requests).toHaveLength(5);
  expect(requests[4]).toContain("/areas/default/resources/primary");

  const recordRequest = page.waitForRequest(/\/resources\/primary\/records\?/u);
  await page.getByRole("link", { name: "Load records" }).click();
  await recordRequest;
});

test("captures rpc overview empty state", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page, {
    rpc: {
      realms: [],
      stats: {
        failure_total: 0,
        invalid_sequence_errors_dropped_total: 0,
        invalid_sequence_errors_forwarded_total: 0,
        invalid_sequence_responses_total: 0,
        operations_per_second: 0,
        pending_routes_active: 0,
        request_timeouts_total: 0,
        requests_pending: 0,
        responses_dropped_closed_caller_total: 0,
        responses_missing_pending_total: 0,
        workers_registered: 0,
      },
    },
  });

  await page.goto("/admin/1/rpc");
  await expect(page.getByRole("heading", { name: /RPC inventory/u })).toBeVisible();
  await expect(page.getByText("No RPC resources are currently visible.")).toBeVisible();

  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("rpc-empty-desktop.png"),
    animations: "disabled",
  });
});

test("captures schedule overview empty state", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1200 });
  await mockDomainOverviewApis(page, {
    schedule: {
      realms: [],
      stats: {
        ack_failures_total: 0,
        cancel_persistence_failures_total: 0,
        create_persistence_failures_total: 0,
        executions_per_minute: 0,
        notify_failures_total: 0,
        overdue_normalizations_total: 0,
        pending_fire_claims: 0,
        schedules_active: 0,
        subscriptions_active: 0,
        upsert_persistence_failures_total: 0,
      },
    },
  });

  await page.goto("/admin/1/schedule");
  await expect(page.getByRole("heading", { name: /Schedule inventory/u })).toBeVisible();
  await expect(page.getByText("No schedule resources are currently visible.")).toBeVisible();

  await page.screenshot({
    fullPage: true,
    path: testInfo.outputPath("schedule-empty-desktop.png"),
    animations: "disabled",
  });
});

test.describe("captures domain overview templates", () => {
  for (const overviewPage of domainOverviewPages) {
    test(`captures ${overviewPage.domain} overview on desktop`, async ({ page }, testInfo) => {
      await page.setViewportSize({ width: 1440, height: 1200 });
      await mockDomainOverviewApis(page);
      const detailRequests: string[] = [];
      page.on("request", (request) => {
        if (/\/resources\/[^/?]+(?:\?.*)?$/u.test(request.url()))
          detailRequests.push(request.url());
      });
      await page.goto(overviewPage.path);

      await expect(page.getByRole("heading", { name: overviewPage.heading })).toBeVisible();
      await expect(page.locator("main#main-content")).toHaveCount(1);
      await expect(page.getByRole("table", { name: "Realms" })).toBeVisible();
      await expect(page.locator(".domain-summary-strip")).toHaveCount(0);
      await expect(page.locator(".domain-resource-data-table")).toHaveCount(1);
      expect(detailRequests).toEqual([]);

      await page.screenshot({
        fullPage: true,
        path: testInfo.outputPath(`${overviewPage.domain}-desktop.png`),
        animations: "disabled",
      });
    });

    test(`captures ${overviewPage.domain} overview on mobile`, async ({ page }, testInfo) => {
      await page.setViewportSize({ width: 390, height: 844 });
      await mockDomainOverviewApis(page);
      const detailRequests: string[] = [];
      page.on("request", (request) => {
        if (/\/resources\/[^/?]+(?:\?.*)?$/u.test(request.url()))
          detailRequests.push(request.url());
      });
      await page.goto(overviewPage.path);

      await expect(page.getByRole("heading", { name: overviewPage.heading })).toBeVisible();
      await expect(page.locator("main#main-content")).toHaveCount(1);
      await expect(page.getByRole("table", { name: "Realms" })).toBeVisible();
      await expect(page.locator(".domain-summary-strip")).toHaveCount(0);
      await expect(page.locator(".domain-resource-data-table")).toHaveCount(1);
      await expect(
        page.getByRole("table", { name: "Realms" }).getByRole("link").first(),
      ).toBeVisible();
      expect(
        await page
          .locator(".domain-resource-data-table")
          .evaluate((node) => node.scrollWidth <= node.clientWidth),
      ).toBe(true);
      expect(detailRequests).toEqual([]);

      await page.screenshot({
        fullPage: true,
        path: testInfo.outputPath(`${overviewPage.domain}-mobile.png`),
        animations: "disabled",
      });
    });
  }
});

test.describe("progressive domain drilldown", () => {
  for (const overviewPage of domainOverviewPages) {
    test(`drills ${overviewPage.domain} through realm and area`, async ({ page }) => {
      await page.setViewportSize({ width: 1440, height: 1200 });
      await mockDomainOverviewApis(page);
      const inventoryRequests: string[] = [];
      page.on("request", (request) => {
        const url = new URL(request.url());
        const base = `/api/v1/1/${overviewPage.domain}/`;
        if (
          url.pathname.startsWith(base) &&
          /\/(inventory|realms|areas|resources)$/u.test(url.pathname)
        ) {
          inventoryRequests.push(url.pathname + url.search);
        }
      });
      await page.goto(overviewPage.path);

      const realmTable = page.getByRole("table", { name: "Realms" });
      const realmLink = realmTable.getByRole("link").first();
      await expect(realmLink).toBeVisible();
      expect(inventoryRequests).toHaveLength(1);
      const realmHref = await realmLink.getAttribute("href");
      expect(realmHref).toBeTruthy();
      await realmLink.click();
      await expect(page).toHaveURL(realmHref ?? "");

      const areaTable = page.getByRole("table", { name: "Areas" });
      const areaLink = areaTable.getByRole("link").first();
      await expect(areaLink).toBeVisible();
      expect(inventoryRequests).toHaveLength(2);
      const areaHref = await areaLink.getAttribute("href");
      expect(areaHref).toBeTruthy();
      await areaLink.click();
      await expect(page).toHaveURL(areaHref ?? "");

      await expect(page.getByRole("table", { name: "Resource inventory" })).toBeVisible();
      await expectInventoryEvidence(page, overviewPage.domain, false);
      expect(inventoryRequests).toHaveLength(3);
    });
  }
});
