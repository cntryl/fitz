import { expect, test } from "@playwright/test";
import { applyTheme, expectNoHorizontalOverflow, sprint16Routes } from "./shell/chrome";

const cases = [
  ["/admin/1/kv", "Loading KV tables", "Realms", "light"],
  ["/admin/1/kv", "Loading KV tables", "Realms", "dark"],
  ["/admin/1", "Loading overview status signals", "Issues", "dark"],
  ["/admin/1/sessions", "Loading active sessions", "Live sessions", "light"],
  ["/admin/1/metrics", "Loading metrics snapshot", "Live state", "dark"],
  ["/admin/1/stream/default/ops/primary", "Loading stream state", "Stream state", "light"],
  [
    "/admin/1/schedule/default/ops/primary/handoff",
    "Loading schedule...",
    "Schedule timing",
    "dark",
  ],
] as const;

for (const [path, loading, heading, theme] of cases) {
  test(`shows skeletons until ${path} loads in ${theme} mode`, async ({ page }, testInfo) => {
    // Arrange
    await page.setViewportSize({ width: theme === "dark" ? 390 : 1280, height: 844 });
    await page.emulateMedia({ reducedMotion: "reduce" });
    await applyTheme(page, theme);
    const scenario = sprint16Routes.find((route) => route.path === path)!;
    await scenario.setup(page);
    let release!: () => void;
    const pending = new Promise<void>((resolve) => {
      release = resolve;
    });
    await page.route("**/api/v1/1/**", async (route) => {
      await pending;
      await route.fallback();
    });

    // Act
    await page.goto(path);
    const skeletons = page.locator('main [data-slot="skeleton"]');

    // Assert
    try {
      await expect(page.getByRole("status").filter({ hasText: loading })).toHaveCount(1);
      await expect(skeletons.first()).toBeVisible();
      expect(
        await skeletons.evaluateAll((nodes) =>
          nodes.every((node) => {
            const { width, height } = node.getBoundingClientRect();
            return width > 0 && height > 0;
          }),
        ),
      ).toBe(true);
      await expect(skeletons.first()).toHaveAttribute("aria-hidden", "true");
      await expect(skeletons.first()).toHaveCSS("animation-name", "none");
      await expect(skeletons.first()).not.toHaveCSS("background-image", "none");
      await expectNoHorizontalOverflow(page);
      await page.screenshot({ path: testInfo.outputPath("loading.png") });
    } finally {
      release();
    }
    await expect(page.getByRole("heading", { name: heading, exact: true })).toBeVisible();
    await expect(skeletons).toHaveCount(0);
  });
}
