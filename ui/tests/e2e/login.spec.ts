import { expect, test } from "@playwright/test";
import { mockAdminFeatures, mockCredentialLogin, mockPendingLogout } from "./shell/api-fixtures";

test("should_center_the_credential_form_in_the_full_viewport", async ({ page }) => {
  // Arrange
  await mockCredentialLogin(page);
  await page.goto("/login");
  await expect(
    page.getByRole("heading", { level: 1, name: "Sign in to Fitz Admin" }),
  ).toBeVisible();
  const viewport = page.viewportSize();

  // Act
  const pageBounds = await page.getByRole("main").boundingBox();
  const pagePadding = await page.getByRole("main").evaluate((element) => {
    const styles = getComputedStyle(element);
    return { inlineEnd: styles.paddingRight, inlineStart: styles.paddingLeft };
  });
  const panelBounds = await page.locator(".auth-panel").boundingBox();

  // Assert
  expect(viewport).not.toBeNull();
  expect(pageBounds).not.toBeNull();
  expect(panelBounds).not.toBeNull();
  if (!viewport || !pageBounds || !panelBounds) return;

  expect(pagePadding).toEqual({ inlineEnd: "24px", inlineStart: "24px" });
  expect(pageBounds.width).toBeGreaterThanOrEqual(viewport.width - 1);
  expect(pageBounds.height).toBeGreaterThanOrEqual(viewport.height - 1);
  expect(panelBounds.width).toBe(384);
  expect(Math.abs(panelBounds.x + panelBounds.width / 2 - viewport.width / 2)).toBeLessThanOrEqual(
    1,
  );
  expect(
    Math.abs(panelBounds.y + panelBounds.height / 2 - viewport.height / 2),
  ).toBeLessThanOrEqual(1);
  await expect(page.locator(".auth-panel img.fitz-brand-logo")).toBeVisible();
  await expect(page.locator("header, footer")).toHaveCount(0);
});

test("should_preserve_mobile_padding_around_the_login_card", async ({ page }) => {
  // Arrange
  await page.setViewportSize({ width: 360, height: 800 });
  await mockCredentialLogin(page);
  await page.goto("/login");
  await expect(
    page.getByRole("heading", { level: 1, name: "Sign in to Fitz Admin" }),
  ).toBeVisible();

  // Act
  const pagePadding = await page.getByRole("main").evaluate((element) => {
    const styles = getComputedStyle(element);
    return { inlineEnd: styles.paddingRight, inlineStart: styles.paddingLeft };
  });
  const panelBounds = await page.locator(".auth-panel").boundingBox();

  // Assert
  expect(pagePadding).toEqual({ inlineEnd: "16px", inlineStart: "16px" });
  expect(panelBounds).not.toBeNull();
  expect(panelBounds?.x).toBe(16);
  expect(panelBounds?.width).toBe(328);
});

test("renders truthful open-access state when authentication is disabled", async ({ page }) => {
  await mockAdminFeatures(page);
  await page.goto("/login");

  await expect(page.getByRole("heading", { level: 1, name: "Open access" })).toBeVisible();
  await expect(page.getByText("No credentials required")).toBeVisible();
  await expect(page.getByLabel("Username")).toHaveCount(0);
  await expect(page.getByLabel("Password")).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Continue to Fitz Admin" })).toBeVisible();
  await expect(page.locator(".auth-panel img.fitz-brand-logo")).toBeVisible();
  await expect(page).toHaveTitle("Sign in · Fitz Admin");
  await expect(page.locator("main#main-content")).toBeFocused();
  await expect(page.locator("header, footer")).toHaveCount(0);
});

test("should_show_logout_progress_while_the_session_is_cleared", async ({ page }) => {
  // Arrange
  await mockPendingLogout(page);
  await page.goto("/logout");
  await expect(page.getByRole("heading", { level: 1, name: "Signing out" })).toBeVisible();
  const viewport = page.viewportSize();

  // Act
  const panelBounds = await page.locator(".auth-panel").boundingBox();

  // Assert
  expect(viewport).not.toBeNull();
  expect(panelBounds).not.toBeNull();
  if (!viewport || !panelBounds) return;

  expect(panelBounds.width).toBe(384);
  expect(Math.abs(panelBounds.x + panelBounds.width / 2 - viewport.width / 2)).toBeLessThanOrEqual(
    1,
  );
  expect(
    Math.abs(panelBounds.y + panelBounds.height / 2 - viewport.height / 2),
  ).toBeLessThanOrEqual(1);
  await expect(page.locator(".auth-panel img.fitz-brand-logo")).toBeVisible();
  await expect(page.getByText("Fitz Admin", { exact: true })).toBeVisible();
  await expect(page.getByText("Clearing your Fitz Admin session.")).toBeVisible();
  await expect(page.locator("header, footer")).toHaveCount(0);
});

test("should_redirect_to_login_after_logout_completes", async ({ page }) => {
  // Arrange
  await mockCredentialLogin(page);

  // Act
  await page.goto("/logout");

  // Assert
  await expect(page).toHaveURL(/\/login$/u);
});
