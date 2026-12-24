import { navigate } from "@askrjs/askr/router";
import { domainHref, type DomainSegment } from "@/shared/navigation/domains";
import type { DeepReadonly } from "@/shared/types";

interface WebMCPTool {
  readonly name: string;
  readonly description: string;
  readonly inputSchema: {
    readonly type: "object";
    readonly properties: Readonly<Record<string, unknown>>;
    readonly required: readonly string[];
  };
  readonly execute: (input: Readonly<Record<string, unknown>>) => string;
}

interface WebMCPContext {
  readonly registerTool: (
    tool: WebMCPTool,
    options?: DeepReadonly<{ readonly signal?: AbortSignal }>,
  ) => Promise<void> | void;
  readonly unregisterTool?: (name: string) => Promise<void> | void;
}

type WebMCPDocument = Document & {
  readonly modelContext?: WebMCPContext;
};

export type WebMCPNavigationDestination =
  | "overview"
  | "sessions"
  | "diagnostics"
  | "metrics"
  | DomainSegment;

const destinations = [
  "overview",
  "sessions",
  "diagnostics",
  "metrics",
  "stream",
  "kv",
  "schedule",
  "queue",
  "lease",
  "notice",
  "rpc",
] as const;

export function navigationTarget(destination: WebMCPNavigationDestination, routeFamily = "1") {
  if (!/^\d+$/u.test(routeFamily)) {
    throw new Error("routeFamily must contain only digits.");
  }

  if (destination === "overview") return `/admin/${encodeURIComponent(routeFamily)}`;
  if (destination === "sessions") return `/admin/${encodeURIComponent(routeFamily)}/sessions`;
  if (destination === "diagnostics") return `/admin/${encodeURIComponent(routeFamily)}/diagnostics`;
  if (destination === "metrics") return `/admin/${encodeURIComponent(routeFamily)}/metrics`;

  return domainHref(destination, routeFamily);
}

export function registerFitzWebMCP(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- a browser document cannot be read-only.
  targetDocument: Document = document,
) {
  const webMCPDocument = targetDocument as WebMCPDocument;
  if (!webMCPDocument.modelContext) return null;

  const controller = new AbortController();

  const registration = webMCPDocument.modelContext.registerTool(
    {
      name: "navigate_fitz_admin",
      description:
        "Navigate the Fitz admin UI to an overview, infrastructure page, or messaging domain.",
      inputSchema: {
        type: "object",
        properties: {
          destination: {
            type: "string",
            enum: [...destinations],
            description: "Fitz admin page to open.",
          },
          routeFamily: {
            type: "string",
            pattern: "^\\d+$",
            description: "Numeric broker route-family identifier.",
          },
        },
        required: ["destination"],
      },
      execute: (input) => {
        const destination = destinations.find((candidate) => candidate === input.destination);
        if (destination === undefined) {
          throw new Error("destination must be a supported Fitz admin page.");
        }

        const routeFamily = typeof input.routeFamily === "string" ? input.routeFamily : "1";
        const target = navigationTarget(destination, routeFamily);

        navigate(target);
        return `Navigated to ${target}.`;
      },
    },
    { signal: controller.signal },
  );

  void Promise.resolve(registration).catch((error: unknown) => {
    if (!controller.signal.aborted) {
      console.error("Unable to register the Fitz WebMCP tool.", error);
    }
  });

  const cleanup = () => {
    controller.abort();
  };
  targetDocument.defaultView?.addEventListener("pagehide", cleanup, { once: true });

  return controller;
}
