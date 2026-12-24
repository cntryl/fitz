import { createSPA } from "@askrjs/askr/boot";
import { sessionRouteAuth } from "@/features/session/session-auth";
import { registerFitzWebMCP } from "@/shared/webmcp";
import { routeRegistry } from "./pages/_routes";

// Create and start the SPA
void createSPA({
  root: document.querySelector<HTMLElement>("#app")!,
  registry: routeRegistry,
  auth: sessionRouteAuth,
});

registerFitzWebMCP();
