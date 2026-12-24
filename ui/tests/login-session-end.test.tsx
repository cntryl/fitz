import { cleanupApp, createSPA } from "@askrjs/askr/boot";
import { createRouteRegistry, navigate, route } from "@askrjs/askr/router";
import { ThemeScope } from "@askrjs/themes/theme";
import { afterEach, beforeEach, expect, it, vi } from "vite-plus/test";
import type { SessionState } from "@/features/session/session-models";
import AppLayout from "@/pages/app/_layout";
import LoginPage from "@/pages/auth/login";

const session = vi.hoisted(() => ({ load: vi.fn<() => Promise<SessionState | null>>() }));

vi.mock("@/features/session/session-service", () => ({
  sessionService: { getCurrentSession: session.load },
}));

const signedIn: SessionState = {
  authRequired: true,
  authenticated: true,
  oidcEnabled: true,
  routeFamilies: ["1"],
  routeFamiliesWildcard: false,
  username: "operator",
};
const signedOut: SessionState = { ...signedIn, authenticated: false, username: "" };

const opened = vi.fn<(url: string) => void>();

beforeEach(() => {
  // The browser's own location cannot be spied on. This one reads from it.
  const browser = window.location;
  vi.stubGlobal("location", {
    get hash() {
      return browser.hash;
    },
    get href() {
      return browser.href;
    },
    get origin() {
      return browser.origin;
    },
    get pathname() {
      return browser.pathname;
    },
    get search() {
      return browser.search;
    },
    replace: opened,
  });
});

afterEach(() => {
  cleanupApp("app");
  document.body.innerHTML = "";
  session.load.mockReset();
  opened.mockReset();
  vi.unstubAllGlobals();
});

/** Work on a page with a valid session. */
async function openQueuePage() {
  document.body.innerHTML = '<div id="app"></div>';
  window.history.pushState({}, "", "/admin/1/queue");
  const root = document.querySelector<HTMLElement>("#app");
  if (!root) throw new Error("Missing test app root");
  await createSPA({
    root,
    registry: createRouteRegistry(() => {
      route("/admin/1/queue", () => (
        <ThemeScope defaultTheme="system" storageKey="fitz-admin-theme">
          <AppLayout>
            <section>Queue content</section>
          </AppLayout>
        </ThemeScope>
      ));
      route("/login", LoginPage);
    }),
  });
  await vi.waitFor(() => {
    expect(root.textContent).toContain("Queue content");
  });
}

it("opens the provider when the session has ended since the page before", async () => {
  // Arrange
  session.load.mockResolvedValueOnce(signedIn);
  session.load.mockResolvedValue(signedOut);
  await openQueuePage();

  // Act
  navigate("/login?next=%2Fadmin%2F1%2Fkv");

  // Assert
  await vi.waitFor(() => {
    expect(opened).toHaveBeenCalledWith("/api/v1/session/oidc/start?next=%2Fadmin%2F1%2Fkv");
  });
  expect(window.location.pathname).toBe("/login");
});

it("returns to the page when the session is still valid", async () => {
  // Arrange
  session.load.mockResolvedValue(signedIn);
  await openQueuePage();

  // Act
  navigate("/login?next=%2Fadmin%2F1%2Fqueue");

  // Assert
  await vi.waitFor(() => {
    expect(session.load).toHaveBeenCalledTimes(2);
  });
  await vi.waitFor(() => {
    expect(window.location.pathname).toBe("/admin/1/queue");
  });
  expect(opened).not.toHaveBeenCalled();
});

it("waits for the person when a valid session was refused", async () => {
  // Arrange
  session.load.mockResolvedValue(signedIn);
  await openQueuePage();

  // Act
  navigate("/login?next=%2Fadmin%2F1%2Fqueue&refused=1");

  // Assert
  const again = await vi.waitFor(() => {
    const button = [...document.querySelectorAll("button")].find(
      (candidate) => candidate.textContent === "Sign in again",
    );
    if (!button) throw new Error("Missing sign-in button");
    return button;
  });
  expect(window.location.pathname).toBe("/login");
  expect(opened).not.toHaveBeenCalled();
  again.click();
  expect(opened).toHaveBeenCalledWith("/api/v1/session/oidc/start?next=%2Fadmin%2F1%2Fqueue");
});

it("shows no refusal while a retry waits for the answer", async () => {
  // Arrange
  session.load.mockResolvedValueOnce(signedIn);
  session.load.mockRejectedValueOnce(new Error("unavailable"));
  await openQueuePage();
  navigate("/login?next=%2Fadmin%2F1%2Fqueue&refused=1");
  const retry = await vi.waitFor(() => {
    const button = [...document.querySelectorAll("button")].find(
      (candidate) => candidate.textContent === "Retry",
    );
    if (!button) throw new Error("Missing retry button");
    return button;
  });
  let finish!: (state: SessionState) => void;
  session.load.mockReturnValueOnce(
    new Promise((resolve) => {
      finish = resolve;
    }),
  );

  // Act
  retry.click();

  // Assert
  await vi.waitFor(() => {
    expect(session.load).toHaveBeenCalledTimes(3);
  });
  expect(document.body.textContent).toContain("Checking sign-in options");
  expect(document.body.textContent).not.toContain("Sign in again");
  finish(signedOut);
  await vi.waitFor(() => {
    expect(opened).toHaveBeenCalledWith("/api/v1/session/oidc/start?next=%2Fadmin%2F1%2Fqueue");
  });
});

it("opens the provider when a refused session has ended", async () => {
  // Arrange
  session.load.mockResolvedValueOnce(signedIn);
  session.load.mockResolvedValue(signedOut);
  await openQueuePage();

  // Act
  navigate("/login?next=%2Fadmin%2F1%2Fqueue&refused=1");

  // Assert
  await vi.waitFor(() => {
    expect(opened).toHaveBeenCalledWith("/api/v1/session/oidc/start?next=%2Fadmin%2F1%2Fqueue");
  });
});
