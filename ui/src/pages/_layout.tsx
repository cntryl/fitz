import "../styles/index.css";
import { invalidateOnInterval } from "@askrjs/askr/data";
import { ThemeScope } from "@askrjs/themes/theme";
import { SYSTEM_OVERVIEW_KEY } from "@/features/system/system-query";
import { ACTIVITY_KEY } from "@/features/overview/activity-query";
import { MESSAGING_TOPOLOGY_KEY } from "@/features/topology/topology-query";
import { appConfig } from "@/shared/config";

export default function RootLayout({ children }: { readonly children?: unknown }) {
  for (const key of [MESSAGING_TOPOLOGY_KEY, SYSTEM_OVERVIEW_KEY, ACTIVITY_KEY]) {
    invalidateOnInterval(key, {
      activeOn: "/admin/{family}",
      intervalMs: appConfig.dashboardPollIntervalMs,
      visibleOnly: true,
    });
  }

  return (
    <ThemeScope defaultTheme="system" storageKey="fitz-admin-theme">
      {children}
    </ThemeScope>
  );
}
