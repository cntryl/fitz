import { askr } from "@askrjs/vite";
import { askrLint } from "@askrjs/lint";
import autoprefixer from "autoprefixer";
import { defineConfig, type UserConfig } from "vite-plus";
import { fitzMockApiPlugin } from "./dev/mock-api.ts";

function fileUrlPath(path: string) {
  return decodeURIComponent(new URL(path, import.meta.url).pathname).replace(
    /^\/([A-Za-z]:\/)/u,
    "$1",
  );
}

const srcDir = fileUrlPath("./src");
const useMockApi =
  process.env.VITE_FITZ_MOCK_API === "1" || process.env.VITE_FITZ_MOCK_API === "true";

const config = {
  fmt: {
    ignorePatterns: ["src/adapters/generated/**"],
  },
  lint: {
    ...askrLint,
    // As strict as clippy::all with clippy::pedantic in the Rust workspace.
    categories: {
      correctness: "error",
      suspicious: "error",
      perf: "error",
      pedantic: "error",
    },
    rules: {
      ...askrLint.rules,
      // The limits of the repository: 1,000 lines a file, 100 lines a function.
      "max-lines": ["error", { max: 1000 }],
      "max-lines-per-function": ["error", { max: 100 }],
      // DOM events and most library types cannot be declared readonly.
      "typescript/prefer-readonly-parameter-types": [
        "error",
        { ignoreInferredTypes: true, treatMethodsAsReadonly: true },
      ],
    },
    ignorePatterns: ["dist/**", "coverage/**", "src/adapters/generated/**"],
    options: {
      typeAware: true,
      typeCheck: true,
    },
  },
  plugins: [
    ...(useMockApi ? [fitzMockApiPlugin()] : []),
    askr({
      optimizeTemplates: true,
    }),
  ],
  css: {
    transformer: "postcss" as const,
    postcss: {
      plugins: [autoprefixer()],
    },
  },
  base: "/",
  server: {
    port: 5173,
    open: true,
    proxy: {
      // Proxy API calls to Fitz backend
      "/api": {
        target: "http://localhost:4090",
        changeOrigin: true,
      },
      "/ws": {
        target: "ws://localhost:4090",
        ws: true,
      },
    },
  },
  resolve: {
    alias: [
      {
        find: "@",
        replacement: srcDir,
      },
    ],
  },
  build: {
    emptyOutDir: false,
    // Vite's default list, but Firefox 115: toSorted is not in 114 and nothing adds it.
    target: ["chrome111", "edge111", "firefox115", "safari16.4", "ios16.4"],
    sourcemap: true,
  },
  test: {
    environment: "jsdom",
    exclude: ["**/dist/**", "**/node_modules/**", "tests/e2e/**"],
    globals: true,
    coverage: {
      reporter: ["text", "json", "html"],
    },
  },
} satisfies UserConfig;

export default defineConfig(config);
