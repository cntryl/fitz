import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { createDataRuntime } from "@askrjs/askr/data";
import { createRouteRegistry, route } from "@askrjs/askr/router";
import { click, renderRoute, type RenderResult } from "@askrjs/askr/testing";
import DomainResourceInventoryTable from "@/components/shared/domain-resource-inventory-table";
import QueueResourcePage from "@/features/queue/queue-resource-page";
import { domainResourceRoutePath } from "@/shared/navigation/domains";

vi.mock("@/adapters", async (importOriginal) => {
  const original = await importOriginal<typeof import("@/adapters")>();

  return {
    ...original,
    // Request needs an absolute URL outside a browser; everything else is the app's client.
    apiv1: original.createApiClient({ ...original.clientOptions, baseUrl: "http://broker.test" }),
  };
});

const listPath = "/admin/1/queue/default/ops";
const deadLetter = {
  area: "ops",
  attempts: 1,
  dead_lettered_at: "2026-01-01T00:00:00Z",
  family: 1,
  message_id: 7,
  reason: "expired",
  realm: "default",
  resource: "jobs",
};

type Sent = Pick<Request, "method" | "url">;

let rendered: RenderResult | null = null;

function brokerAnswer(request: Sent) {
  if (request.method === "DELETE") return Response.json({ success: true });
  if (new URL(request.url).pathname.endsWith("/dead-letters")) {
    return Response.json({ messages: [deadLetter], truncated: false });
  }
  return Response.json({ error: "not stubbed" }, { status: 404 });
}

function stubBroker() {
  const requests: Sent[] = [];
  vi.stubGlobal("fetch", (request: Sent) => {
    requests.push(request);
    return Promise.resolve(brokerAnswer(request));
  });
  return requests;
}

/** The names the broker was asked about, as its router reads them. */
function requestedNames(requests: readonly Sent[], method = "GET") {
  return requests
    .filter((request) => request.method === method)
    .map((request) => /\/resources\/([^/]+)/u.exec(new URL(request.url).pathname)?.[1])
    .filter((segment) => segment !== undefined)
    .map((segment) => decodeURIComponent(segment));
}

async function open(url: string, names: readonly string[] = [], basePath?: string) {
  document.body.innerHTML = '<div id="app"></div>';
  const inventory = {
    domain: "queue" as const,
    realms: [{ realm: "default", areas: [{ area: "ops", resources: [...names] }] }],
  };
  rendered = await renderRoute({
    container: document.querySelector("#app")!,
    dataRuntime: createDataRuntime(),
    registry: createRouteRegistry(
      () => {
        route("/admin/{family}/queue/{realm}/{area}", () => (
          <DomainResourceInventoryTable
            domain="queue"
            emptyDescription="None"
            inventory={inventory}
            title="Resources"
          />
        ));
        route(domainResourceRoutePath("queue"), QueueResourcePage);
      },
      basePath === undefined ? undefined : { basePath },
    ),
    url,
  });
  return rendered.root;
}

function follow(root: Pick<Element, "querySelectorAll">, name: string) {
  const link = [...root.querySelectorAll("tbody a")].find(
    (anchor) => anchor.textContent === `queue://default/ops/${name}`,
  );
  click(link!);
}

afterEach(() => {
  rendered?.cleanup();
  rendered = null;
  document.body.innerHTML = "";
  vi.unstubAllGlobals();
});

describe("resource names from the URL", () => {
  it.each([
    "a%2fb",
    "a%5cb",
    "a%252fb",
    "%2F%2f",
    "a\\b",
    "%",
    "a%2Fb",
    "a%252Fb",
    "a%5Cb",
    "a+b",
    "a b",
    "überfluß 名",
    "a?b#c",
  ])("requests the resource '%s' that the list links to", async (name) => {
    // Arrange
    const requests = stubBroker();
    const root = await open(listPath, [name]);

    // Act
    follow(root, name);

    // Assert
    await vi.waitFor(() => {
      expect(requestedNames(requests)).toContain(name);
    });
    expect(new Set(requestedNames(requests))).toEqual(new Set([name]));
  });

  it("purges from the resource that was opened, not one that differs in case", async () => {
    // Arrange
    const requests = stubBroker();
    const root = await open(listPath, ["jobs%2fx", "jobs%2Fx"]);
    follow(root, "jobs%2fx");
    await vi.waitFor(() => {
      expect(document.body.textContent).toContain("Inspect messages");
    });
    click(
      [...root.querySelectorAll("a")].find((anchor) => anchor.textContent === "Inspect messages")!,
    );
    await vi.waitFor(() => {
      expect(document.querySelector('button[aria-label="Purge message 7"]')).not.toBeNull();
    });
    click(document.querySelector('button[aria-label="Purge message 7"]')!);
    await vi.waitFor(() => {
      expect(document.querySelector('[role="alertdialog"]')).not.toBeNull();
    });

    // Act
    click(
      [...document.querySelectorAll('[role="alertdialog"] button')].find(
        (button) => button.textContent === "Purge message",
      )!,
    );

    // Assert
    await vi.waitFor(() => {
      expect(requestedNames(requests, "DELETE")).toEqual(["jobs%2fx"]);
    });
    expect(new Set(requestedNames(requests))).toEqual(new Set(["jobs%2fx"]));
  });

  it.each(["jobs%", "jobs%FF", "a%20b%"])(
    "keeps a hand-typed segment that cannot be decoded as written: %s",
    async (segment) => {
      // Arrange
      const requests = stubBroker();

      // Act
      const root = await open(`${listPath}/${segment}`);

      // Assert
      await vi.waitFor(() => {
        expect(requestedNames(requests)).toContain(segment);
      });
      expect(new Set(requestedNames(requests))).toEqual(new Set([segment]));
      expect(root.textContent).toContain(segment);
    },
  );
});

describe("resource names from the URL: addresses", () => {
  it.each([
    ["a trailing slash", `${listPath}/a%252fb/`, undefined],
    ["a query string and a fragment", `${listPath}/a%252fb?q=%252F#%2f`, undefined],
    ["a base path", `/console${listPath}/a%252fb/?q=1`, "/console"],
  ])("reads the name from an address with %s", async (_, url, basePath) => {
    // Arrange
    const requests = stubBroker();

    // Act
    await open(url, [], basePath);

    // Assert
    await vi.waitFor(() => {
      expect(requestedNames(requests)).toContain("a%2fb");
    });
    expect(new Set(requestedNames(requests))).toEqual(new Set(["a%2fb"]));
  });
});
