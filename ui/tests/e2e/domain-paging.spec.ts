import type { ReadonlyPage } from "../readonly";
import { expect, test } from "@playwright/test";
import { mockDomainOverviewApis } from "./shell/api-fixtures";

const area = "/api/v1/1/lease/realms/default/areas/default/resources";

function lease(resource: string, waiters: number) {
  return { resource, active_leases: 1, waiters, oldest_lease_age_seconds: 5 };
}

/** Two pages of leases. The later requests are slow, as a busy broker's are. */
async function mockLeasePages(page: ReadonlyPage) {
  await mockDomainOverviewApis(page);
  await page.route(`**${area}**`, async (route) => {
    const cursor = new URL(route.request().url()).searchParams.get("cursor");
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 300);
    });
    if (cursor === "refused") {
      await route.fulfill({ status: 400, json: { error: "Invalid cursor query parameter" } });
      return;
    }
    await route.fulfill({
      json: {
        realm: "default",
        area: "default",
        resources: cursor === null ? [lease("first", 1)] : [lease("second", 2)],
        ...(cursor === null ? { next_cursor: "second-page" } : {}),
      },
    });
  });
}

const search = (page: ReadonlyPage) => page.getByRole("searchbox", { name: /Search/u });
const row = (page: ReadonlyPage, name: string) =>
  page.getByRole("link", { name: `lease://default/default/${name}` });

async function openSecondPage(page: ReadonlyPage) {
  await page.goto("/admin/1/lease/default/default");
  await page.getByRole("button", { name: "Next page" }).click();
  await expect(row(page, "second")).toBeVisible();
}

/** The Stream and KV pages browse `/inventory`, which pages by name with `after`. */
async function mockInventoryPages(page: ReadonlyPage, domain: "kv" | "stream") {
  await mockDomainOverviewApis(page);
  await page.route(`**/api/v1/1/${domain}/inventory**`, async (route) => {
    const after = new URL(route.request().url()).searchParams.get("after");
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 300);
    });
    const name = after === null ? "first" : "second";
    const entry = domain === "kv" ? { resource: name } : { name };
    await route.fulfill({
      json: { entries: [entry], next_after: after === null ? "first" : null },
    });
  });
}

for (const domain of ["lease", "kv", "stream"] as const) {
  test(`keeps the ${domain} search box when it is emptied on a later page`, async ({ page }) => {
    await (domain === "lease" ? mockLeasePages(page) : mockInventoryPages(page, domain));
    await page.goto(`/admin/1/${domain}/default/default`);
    await page.getByRole("button", { name: "Next page" }).click();
    await expect(
      page.getByRole("link", { name: `${domain}://default/default/second` }),
    ).toBeVisible();

    await search(page).click();
    await page.keyboard.type("x");
    await page.keyboard.press("Backspace");
    await page.keyboard.type("r07", { delay: 40 });

    await expect(search(page)).toHaveValue("r07");
    await expect(search(page)).toBeFocused();
    expect(new URL(page.url()).searchParams.get("after")).toBeNull();
  });
}

test("keeps the focus in the search box when the search is cleared", async ({ page }) => {
  await mockLeasePages(page);
  await openSecondPage(page);
  await search(page).fill("x");

  await page.getByRole("button", { name: "Clear search" }).click();

  await expect(row(page, "first")).toBeVisible();
  await expect(search(page)).toBeFocused();
});

test("moves the focus to the list after Next page and First page", async ({ page }) => {
  await mockLeasePages(page);
  const heading = page.getByRole("heading", { name: "Resource inventory" });

  await openSecondPage(page);
  await expect(heading).toBeFocused();
  await page.getByRole("button", { name: "First page" }).click();

  await expect(row(page, "first")).toBeVisible();
  await expect(heading).toBeFocused();
});

test("says that a sort covers only the page shown", async ({ page }) => {
  await mockLeasePages(page);
  await page.goto("/admin/1/lease/default/default");
  const note = page.getByRole("status").filter({ hasText: "this page" });
  await expect(note).toHaveText("Sorting covers this page only");

  await page.getByRole("button", { name: "Sort by Waiters, not sorted" }).click();

  await expect(note).toHaveText("Sorted within this page");
});

test("shows the first page, and its address, for a refused cursor", async ({ page }) => {
  await mockLeasePages(page);
  await page.goto("/admin/1/lease");
  await page.goto("/admin/1/lease/default/default?after=refused");

  await expect(row(page, "first")).toBeVisible();
  await expect(page).toHaveURL(/\/admin\/1\/lease\/default\/default$/u);
  await expect(page.getByRole("button", { name: "First page" })).toHaveCount(0);
  await page.goBack();
  await expect(page).toHaveURL(/\/admin\/1\/lease$/u);
});
