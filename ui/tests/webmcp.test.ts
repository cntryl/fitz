import { navigate } from "@askrjs/askr/router";
import { navigationTarget, registerFitzWebMCP } from "@/shared/webmcp";
import { describe, expect, it, vi } from "vite-plus/test";

vi.mock("@askrjs/askr/router", async (importOriginal) => {
  const original = await importOriginal<typeof import("@askrjs/askr/router")>();
  return {
    ...original,
    navigate: vi.fn(),
  };
});

type Tool = Readonly<{
  name: string;
  execute: (input: Readonly<Record<string, unknown>>) => string;
}>;

describe("Fitz WebMCP", () => {
  it("should build route-family-aware navigation targets", () => {
    // Arrange
    // Act
    // Assert
    expect(navigationTarget("queue", "42")).toBe("/admin/42/queue");
  });

  it("should register a navigation tool with the document model context", () => {
    // Arrange
    const registered: Tool[] = [];
    const modelContext = {
      registerTool: vi.fn((tool: Tool) => {
        registered.push(tool);
      }),
    };
    Object.defineProperty(document, "modelContext", {
      configurable: true,
      value: modelContext,
    });

    // Act
    const controller = registerFitzWebMCP(document);
    const result = registered[0]?.execute({
      destination: "metrics",
      routeFamily: "7",
    });

    // Assert
    expect(controller).not.toBeNull();
    expect(modelContext.registerTool).toHaveBeenCalledOnce();
    expect(navigate).toHaveBeenCalledWith("/admin/7/metrics");
    expect(result).toBe("Navigated to /admin/7/metrics.");
  });
});
