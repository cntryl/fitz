/// <reference types="vite/client" />
import "vite-plus/test/globals";

declare global {
  interface ImportMetaEnv {
    readonly VITE_FITZ_DASHBOARD_POLL_INTERVAL_MS?: string;
    readonly VITE_FITZ_ENVIRONMENT_LABEL?: string;
    readonly VITE_FITZ_LOG_LEVEL?: string;
    readonly VITE_FITZ_REQUEST_TIMEOUT_MS?: string;
  }
}
