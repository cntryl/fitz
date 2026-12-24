import { cleanupApp, createSPA } from "@askrjs/askr/boot";
import { createRouteRegistry, route } from "@askrjs/askr/router";
import { click } from "@askrjs/askr/testing";
import { ThemeScope } from "@askrjs/themes/theme";
import { afterEach, expect, it, vi } from "vite-plus/test";
import type { SessionState } from "@/features/session/session-models";
import AppLayout from "@/pages/app/_layout";

const session = vi.hoisted(() => ({ load: vi.fn<() => Promise<SessionState>>() }));

vi.mock("@/features/session/session-service", () => ({
  sessionService: { getCurrentSession: session.load },
}));

const signedIn: SessionState = {
  authRequired: true,
  authenticated: true,
  routeFamilies: ["1", "7"],
  routeFamiliesWildcard: false,
  username: "root",
};

/** Open a page of family 7 while the session is still being asked for. */
async function openFamilyPage() {
  document.body.innerHTML = '<div id="app"></div>';
  window.history.pushState({}, "", "/admin/7/queue");
  const root = document.querySelector<HTMLElement>("#app");
  if (!root) throw new Error("Missing test app root");
  await createSPA({
    root,
    registry: createRouteRegistry(() => {
      route("/admin/7/queue", () => (
        <ThemeScope defaultTheme="system" storageKey="fitz-admin-theme">
          <AppLayout>
            <section>Workspace content</section>
          </AppLayout>
        </ThemeScope>
      ));
    }),
  });
  return root;
}

afterEach(() => {
  cleanupApp("app");
  document.body.innerHTML = "";
  session.load.mockReset();
});

it("does not report a family as missing while the session loads", async () => {
  let finish!: (state: SessionState) => void;
  session.load.mockReturnValue(
    new Promise((resolve) => {
      finish = resolve;
    }),
  );

  const root = await openFamilyPage();

  await vi.waitFor(() => {
    expect(root.textContent).toContain("Loading available Route Families");
  });
  expect(root.textContent).not.toContain("Route Family not found");

  finish(signedIn);
  await vi.waitFor(() => {
    expect(root.textContent).toContain("Workspace content");
  });
});

it("offers a retry instead of a 404 when the session cannot be loaded", async () => {
  session.load.mockRejectedValueOnce(new Error("Session lookup failed"));
  session.load.mockResolvedValue(signedIn);

  const root = await openFamilyPage();

  await vi.waitFor(() => {
    expect(root.textContent).toContain("Unable to load Route Families");
  });
  expect(root.textContent).not.toContain("Route Family not found");

  const retry = [...root.querySelectorAll("button")].find((button) =>
    button.textContent?.includes("Retry"),
  );
  if (!retry) throw new Error("Missing retry button");
  click(retry);
  await vi.waitFor(() => {
    expect(root.textContent).toContain("Workspace content");
  });
});
