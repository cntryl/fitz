import { cleanupApp, createSPA } from "@askrjs/askr/boot";
import { createRouteRegistry, route } from "@askrjs/askr/router";
import { click } from "@askrjs/askr/testing";
import { ThemeScope } from "@askrjs/themes/theme";
import { afterEach, expect, it, vi } from "vite-plus/test";
import type { SessionState } from "@/features/session/session-models";
import AppLayout from "@/pages/app/_layout";
import LoginPage from "@/pages/auth/login";

const session = vi.hoisted(() => ({
  load: vi.fn<() => Promise<SessionState | null>>(),
  signIn: vi.fn<() => Promise<void>>(),
}));

vi.mock("@/features/session/session-service", () => ({
  sessionService: { getCurrentSession: session.load, signIn: session.signIn },
}));

const signedIn: SessionState = {
  authRequired: true,
  authenticated: true,
  routeFamilies: ["1", "7"],
  routeFamiliesWildcard: false,
  username: "root",
};

const familyPage = "/admin/7/queue?q=orders";

/** Open a page of family 7, or the login page, while the session is still being asked for. */
async function openPage(path = familyPage) {
  document.body.innerHTML = '<div id="app"></div>';
  window.history.pushState({}, "", path);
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
      route("/login", LoginPage);
    }),
  });
  return root;
}

afterEach(() => {
  cleanupApp("app");
  document.body.innerHTML = "";
  session.load.mockReset();
  session.signIn.mockReset();
});

it("does not report a family as missing while the session loads", async () => {
  let finish!: (state: SessionState) => void;
  session.load.mockReturnValue(
    new Promise((resolve) => {
      finish = resolve;
    }),
  );

  const root = await openPage();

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

  const root = await openPage();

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

it("asks to sign in again when the session has expired, and returns afterwards", async () => {
  session.load.mockResolvedValue(null);

  const root = await openPage();

  await vi.waitFor(() => {
    expect(root.textContent).toContain("Sign in");
  });
  expect(root.textContent).not.toContain("Route Family not found");
  const { pathname, search } = window.location;
  expect(pathname).toBe("/login");
  expect(new URLSearchParams(search).get("next")).toBe(familyPage);
});

/** Sign in on the login page, whose session answer is from before that. */
async function signInForFamilyPage() {
  session.load.mockResolvedValueOnce(null);
  session.signIn.mockResolvedValue();
  const root = await openPage(`/login?${new URLSearchParams({ next: familyPage })}`);
  const form = await vi.waitFor(() => {
    const found = root.querySelector("form");
    if (!found) throw new Error("Missing sign-in form");
    return found;
  });
  for (const input of form.querySelectorAll("input")) input.value = "root";
  form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
  await vi.waitFor(() => {
    expect(window.location.pathname).toBe("/admin/7/queue");
  });
  return root;
}

it("stays on the page after signing in while the new session is still loading", async () => {
  let finish!: (state: SessionState) => void;
  session.load.mockReturnValue(
    new Promise((resolve) => {
      finish = resolve;
    }),
  );

  const root = await signInForFamilyPage();
  await vi.waitFor(() => {
    expect(root.querySelector(".operator-context-root")).not.toBeNull();
  });
  finish(signedIn);

  await vi.waitFor(() => {
    expect(root.textContent).toContain("Workspace content");
  });
  expect(window.location.pathname).toBe("/admin/7/queue");
});

it("stays on the page after signing in when the new session cannot be loaded", async () => {
  session.load.mockRejectedValue(new Error("Session lookup failed"));

  const root = await signInForFamilyPage();

  await vi.waitFor(() => {
    expect(root.querySelector(".operator-context-root")).not.toBeNull();
  });
  expect(root.textContent).not.toContain("Route Family not found");
  expect(window.location.pathname).toBe("/admin/7/queue");
});

it("says that it is loading while the session is asked for again after signing in", async () => {
  // Arrange
  session.load.mockReturnValue(new Promise(() => {}));

  // Act
  const root = await signInForFamilyPage();

  // Assert
  await vi.waitFor(() => {
    expect(root.textContent).toContain("Loading available Route Families");
  });
  expect(root.textContent).not.toContain("No Route Families available");
  expect(root.textContent).not.toContain("Select Route Family");
});
