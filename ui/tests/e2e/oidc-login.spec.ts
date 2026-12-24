import type { ReadonlyPage } from "../readonly";
import { expect, test } from "@playwright/test";

const providerStart = /\/api\/v1\/session\/oidc\/start\?/u;

async function mockOidc(page: ReadonlyPage) {
  await page.route("**/api/v1/features", (route) =>
    route.fulfill({
      json: {
        admin_auth_required: true,
        admin_auth_mode: "protected",
        admin_oidc_enabled: true,
        route_families: [],
        route_families_wildcard: false,
      },
    }),
  );
  await page.route("**/api/v1/session", (route) => route.fulfill({ status: 401 }));
}

test("should start a full browser navigation to the OIDC provider", async ({ page }) => {
  await mockOidc(page);
  await page.route(providerStart, (route) =>
    route.fulfill({ contentType: "text/html", body: "<h1>Provider sign-in</h1>" }),
  );
  const start = page.waitForRequest((request) =>
    new URL(request.url()).pathname.endsWith("/oidc/start"),
  );
  const next = "/admin/1/sessions?view=active";

  await page.goto(next);

  const request = await start;
  expect(request.isNavigationRequest()).toBe(true);
  expect(new URL(request.url()).searchParams.get("next")).toBe(next);
  await expect(page).toHaveURL(providerStart);
});

test("should await an explicit sign-in after OIDC logout", async ({ page }) => {
  await mockOidc(page);
  let starts = 0;
  await page.route(providerStart, (route) => {
    starts += 1;
    return route.fulfill({ contentType: "text/html", body: "<h1>Provider sign-in</h1>" });
  });

  await page.goto("/login?signed_out=1");

  await expect(page.getByRole("heading", { name: "Signed out" })).toBeVisible();
  expect(starts).toBe(0);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page).toHaveURL(providerStart);
});

test("should show session recovery given an unavailable session endpoint", async ({ page }) => {
  await mockOidc(page);
  await page.route("**/api/v1/session", (route) => route.fulfill({ status: 503 }));

  await page.goto("/login");

  await expect(page.getByRole("heading", { name: "Could not verify your session" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Retry" })).toBeVisible();
});

for (const { action, leave, next } of [
  { action: "opening another page", leave: "KV", next: "/admin/1/kv" },
  { action: "refreshing the page", leave: "Refresh queue", next: "/admin/1/queue" },
]) {
  test(`should open the provider when the session ends before ${action}`, async ({ page }) => {
    // Arrange
    await mockOidc(page);
    let ended = false;
    await page.route("**/api/v1/session", (route) =>
      ended
        ? route.fulfill({ status: 401 })
        : route.fulfill({
            json: {
              authenticated: true,
              auth_required: true,
              username: "operator",
              route_families: ["1"],
              route_families_wildcard: false,
            },
          }),
    );
    await page.route("**/api/v1/1/**", (route) =>
      ended ? route.fulfill({ status: 401 }) : route.fulfill({ json: { realms: [] } }),
    );
    await page.route(providerStart, (route) =>
      route.fulfill({ contentType: "text/html", body: "<h1>Provider sign-in</h1>" }),
    );
    await page.goto("/admin/1/queue");
    const control = page
      .getByRole("link", { name: leave, exact: true })
      .or(page.getByRole("button", { name: leave }));
    await expect(control.first()).toBeVisible();

    await expect(page.getByText(/No queue resources are currently visible/u)).toBeVisible();

    // Act
    ended = true;
    await control.first().click();

    // Assert
    await expect(page).toHaveURL(providerStart);
    expect(new URL(page.url()).searchParams.get("next")).toBe(next);
  });
}

test("should not go back and forth when a valid session is refused", async ({ page }) => {
  // Arrange
  await mockOidc(page);
  let sessions = 0;
  await page.route("**/api/v1/session", (route) => {
    sessions += 1;
    return route.fulfill({
      json: {
        authenticated: true,
        auth_required: true,
        username: "operator",
        route_families: ["1"],
        route_families_wildcard: false,
      },
    });
  });
  await page.route("**/api/v1/1/**", (route) => route.fulfill({ status: 401 }));
  await page.route(providerStart, (route) =>
    route.fulfill({ contentType: "text/html", body: "<h1>Provider sign-in</h1>" }),
  );

  // Act
  await page.goto("/admin/1/queue");

  // Assert
  await expect(page.getByRole("heading", { name: "Your session was refused" })).toBeVisible();
  const asked = sessions;
  // A page that goes back and forth asks for the session several times a second.
  await page.waitForTimeout(2000);
  expect(sessions).toBe(asked);
  await page.getByRole("button", { name: "Sign in again" }).click();
  await expect(page).toHaveURL(providerStart);
  expect(new URL(page.url()).searchParams.get("next")).toBe("/admin/1/queue");
});
