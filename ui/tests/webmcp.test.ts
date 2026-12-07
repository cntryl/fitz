import { navigate } from "@askrjs/askr/router";
import { navigationTarget, registerFitzWebMCP } from "@/shared/webmcp";

vi.mock("@askrjs/askr/router", async (importOriginal) => {
  const original = await importOriginal<typeof import("@askrjs/askr/router")>();
  return {
    ...original,
    navigate: vi.fn(),
  };
});

describe("Fitz WebMCP", () => {
  it("should build route-family-aware navigation targets", () => {
    // Arrange
    // Act
    // Assert
    expect(navigationTarget("queue", "42")).toBe("/admin/42/queue");
  });

  it("should register a navigation tool with the document model context", async () => {
    // Arrange
    const registered: Array<{ name: string; execute: (input: Record<string, unknown>) => string }> =
      [];
    const modelContext = {
      registerTool: vi.fn(
        (tool: { name: string; execute: (input: Record<string, unknown>) => string }) => {
          registered.push(tool);
        },
      ),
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
