import type { MessagingTopologyOverview, TopologyState, TrendDirection } from "./topology-models";
import { formatFitzRoute } from "@/shared/navigation/domains";
import { isTopologyDomain, topologyScopeHref } from "./topology-mappers";
import { hasText } from "@/shared/present";

export function humanizeSeconds(seconds: number) {
  if (seconds < 60) return `${seconds}s`;

  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m`;

  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h`;

  return `${Math.floor(hours / 24)}d`;
}

export function incidentSeverity(topology: MessagingTopologyOverview) {
  return topology.diagnostics.incident_summary?.severity ?? "informational";
}

export function incidentTitle(topology: MessagingTopologyOverview) {
  return topology.diagnostics.incident_summary?.title ?? "No incident detected";
}

export function incidentDescription(topology: MessagingTopologyOverview) {
  return topology.diagnostics.incident_summary?.explanation ?? "No active pressure detected.";
}

export function badgeVariant(value: string) {
  if (value === "critical" || value === "high" || value === "blocked" || value === "error") {
    return "danger";
  }
  if (value === "medium" || value === "low" || value === "pressure" || value === "warning") {
    return "warning";
  }
  if (value === "informational" || value === "flowing") return "success";
  return "info";
}

export function stateLabel(state: TopologyState) {
  if (state === "blocked") return "Blocked";
  if (state === "pressure") return "Pressure";
  if (state === "flowing") return "Flowing";
  return "Quiet";
}

export function trendLabel(direction: TrendDirection) {
  if (direction === "rising") return "Rising";
  if (direction === "falling") return "Falling";
  return "Stable";
}

export function scopeText(scope: {
  domain?: string;
  operation?: string | null;
  realm?: string | null;
  area?: string | null;
  resource?: string | null;
}) {
  return hasText(scope.domain) ? formatFitzRoute(scope.domain, scope) : "";
}

export function hotspotHref(hotspot: MessagingTopologyOverview["diagnostics"]["hotspots"][number]) {
  if (!isTopologyDomain(hotspot.domain)) {
    return null;
  }

  return topologyScopeHref(hotspot.domain, {
    area: hotspot.area ?? undefined,
    realm: hotspot.realm ?? undefined,
    resource: hotspot.resource ?? undefined,
  });
}

export function consumerTotal(topology: MessagingTopologyOverview) {
  return topology.lanes.reduce((sum, lane) => sum + lane.consumers + lane.observers, 0);
}
