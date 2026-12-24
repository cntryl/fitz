import type { DomainHeaderProps } from "./domain-header";
import { hasText, isPresent } from "@/shared/present";

type QueryHeaderStatus = NonNullable<DomainHeaderProps["status"]>;

export interface QueryPresentationState {
  readonly data?: unknown;
  readonly error?: unknown;
  readonly loading?: boolean;
  readonly refreshing?: boolean;
  readonly stale?: boolean;
}

export interface QueryReadyStatus {
  readonly label?: string;
  readonly tone?: QueryHeaderStatus["tone"];
}

type QueryFreshnessStatus = NonNullable<QueryHeaderStatus["freshness"]>;

function queryFreshnessBadge(query: QueryPresentationState): QueryFreshnessStatus | undefined {
  if (query.refreshing === true) return { label: "Refreshing", tone: "info" };
  if (isPresent(query.error)) return { label: "Update unavailable", tone: "warning" };
  if (query.stale === true) return { label: "Stale", tone: "warning" };
  if (query.loading === true) return { label: "Updating", tone: "info" };
  return undefined;
}

function hasQueryData(query: QueryPresentationState) {
  return query.data !== null && query.data !== undefined;
}

export function queryHeaderStatus(
  query: QueryPresentationState,
  ready: QueryReadyStatus = {},
): QueryHeaderStatus | undefined {
  const hasData = hasQueryData(query);

  if (hasData) {
    const freshness = queryFreshnessBadge(query);

    if (hasText(ready.label) || freshness) {
      return {
        ...(hasText(ready.label) ? { label: ready.label, tone: ready.tone ?? "success" } : {}),
        ...(freshness ? { freshness } : {}),
      };
    }

    return undefined;
  }

  if (query.loading === true || query.refreshing === true) {
    return {
      label: "Loading",
      tone: "info",
    };
  }

  if (isPresent(query.error)) return { label: "Unavailable", tone: "warning" };
  return undefined;
}

export function queryFreshness(query: QueryPresentationState) {
  const hasData = hasQueryData(query);

  if (query.refreshing === true) return "Refreshing";
  if (isPresent(query.error)) return hasData ? "Stale" : "Unavailable";
  if (query.stale === true) return "Stale";
  if (query.loading === true || !hasData) return "Loading";
  return "Live";
}
