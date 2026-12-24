import { Show } from "@askrjs/askr/control";
import { currentRoute, navigate } from "@askrjs/askr/router";
import { Alert, Button, Block } from "@askrjs/themes/components";
import DomainHeader from "./domain-header";
import type { DomainHeaderProps } from "./domain-header";
import DomainPageFrame from "./domain-page-frame";
import InventorySearch, { SEARCH_CURSOR_QUERY_PARAM } from "./inventory-search";
import DomainScopeInventoryTable from "./domain-scope-inventory-table";
import DomainResourceInventoryTable, {
  domainResourceInventoryRows,
  ROUTE_SEARCH_QUERY_PARAM,
  scopeDomainResourceInventoryRows,
  setRouteSearchQuery,
  type DomainResourceInventory,
  type DomainResourceMetricColumn,
} from "./domain-resource-inventory-table";
import { QueryErrorState, QueryLoadingState, QueryRefreshingState } from "./query-state";
import { formatUnknownError } from "@/shared/errors/format";
import {
  domainScopeHref,
  domainTitleForSegment,
  type DomainSegment,
} from "@/shared/navigation/domains";
import { routeNames } from "@/shared/navigation/route-names";
import { hasText, isPresent } from "@/shared/present";

export interface DomainInventoryQuery<TInventory extends DomainResourceInventory> {
  readonly data?: TInventory | null;
  readonly error?: unknown;
  readonly loading?: boolean;
  readonly refresh: () => unknown;
  readonly refreshing?: boolean;
  readonly stale?: boolean;
}

export interface DomainInventoryPageProps<TInventory extends DomainResourceInventory> {
  readonly domain: DomainSegment;
  readonly emptyDescription: string;
  readonly errorTitle: string;
  readonly eyebrow: string;
  readonly inventory: DomainInventoryQuery<TInventory>;
  readonly loadingDescription: string;
  readonly metricColumns?: readonly DomainResourceMetricColumn[];
  readonly refreshing?: boolean;
  readonly refreshLabel: string;
  readonly refreshingDescription: string;
  readonly status?: DomainHeaderProps["status"];
  readonly tableTitle: string;
  readonly title: string;
}

export default function DomainInventoryPage<TInventory extends DomainResourceInventory>({
  domain,
  emptyDescription,
  errorTitle,
  eyebrow,
  inventory,
  loadingDescription,
  metricColumns = [],
  refreshing,
  refreshLabel,
  refreshingDescription,
  status,
  tableTitle,
  title,
}: DomainInventoryPageProps<TInventory>) {
  const route = currentRoute();
  const { realm, area } = routeNames(route);
  const searchValue = route.query.get(ROUTE_SEARCH_QUERY_PARAM) ?? "";
  const searchCursor = route.query.get(SEARCH_CURSOR_QUERY_PARAM) ?? undefined;
  const serverSearch = (text: string) => (
    <InventorySearch area={area} cursor={searchCursor} domain={domain} realm={realm} text={text} />
  );
  const domainTitle = domainTitleForSegment(domain);
  const scopedRows = area
    ? []
    : scopeDomainResourceInventoryRows(domainResourceInventoryRows(inventory.data), { realm });
  const pageTitle = area ?? realm ?? title;
  const pageEyebrow = area ? `${domainTitle} area` : realm ? `${domainTitle} realm` : eyebrow;
  const onRefresh = () => void inventory.refresh();
  const isRefreshing = refreshing ?? inventory.refreshing;
  const hasScopedInventory = Boolean(realm || area);
  const freshness =
    isRefreshing === true
      ? "Refreshing"
      : !inventory.data && inventory.loading === true
        ? "Loading"
        : !inventory.data && isPresent(inventory.error)
          ? "Unavailable"
          : inventory.data && isPresent(inventory.error)
            ? "Refresh failed"
            : inventory.data && inventory.stale === true
              ? "Stale"
              : inventory.data
                ? "Live"
                : undefined;
  const freshnessBadge =
    freshness && freshness !== "Live"
      ? {
          label: freshness,
          tone:
            freshness === "Refreshing" || freshness === "Loading"
              ? ("info" as const)
              : ("warning" as const),
        }
      : undefined;

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow={pageEyebrow}
          title={pageTitle}
          freshness={freshnessBadge}
          primaryAction={{
            busy: isRefreshing,
            disabled: isRefreshing,
            label: refreshLabel,
            onPress: onRefresh,
          }}
          status={hasScopedInventory ? undefined : status}
        />

        <Show when={!inventory.data && inventory.loading}>
          <QueryLoadingState layout="inventory" description={loadingDescription} />
        </Show>

        <Show when={!inventory.data && inventory.error}>
          <QueryErrorState title={errorTitle} error={inventory.error} onRetry={onRefresh} />
        </Show>

        <Show when={inventory.data}>
          <Block direction="column" gap="sm">
            <Show when={isRefreshing}>
              <QueryRefreshingState description={refreshingDescription} />
            </Show>
            <Show when={inventory.error}>
              <Alert
                variant="warning"
                title="Refresh failed"
                description={`Showing the last available snapshot. ${formatUnknownError(inventory.error)}`}
                actions={
                  <Button variant="outline" onPress={onRefresh}>
                    Retry
                  </Button>
                }
              />
            </Show>
            <Show
              when={area}
              fallback={
                <DomainScopeInventoryTable
                  domain={domain}
                  emptyDescription={emptyDescription}
                  inventory={inventory.data}
                  metricColumns={metricColumns}
                  onSearchChange={(value) => {
                    setRouteSearchQuery(ROUTE_SEARCH_QUERY_PARAM, value);
                  }}
                  realm={realm}
                  rows={scopedRows}
                  searchValue={searchValue}
                  serverSearch={serverSearch}
                />
              }
            >
              <DomainResourceInventoryTable
                domain={domain}
                emptyDescription={emptyDescription}
                inventory={inventory.data}
                metricColumns={metricColumns}
                serverSearch={serverSearch}
                title={tableTitle}
              />
            </Show>
            {hasText(inventory.data?.nextAfter) && !searchValue.trim() ? (
              <Button
                variant="outline"
                onPress={() => {
                  const href = domainScopeHref(domain, { realm, area });
                  navigate(
                    `${href}?${new URLSearchParams({ after: inventory.data?.nextAfter ?? "" })}`,
                  );
                }}
              >
                Next page
              </Button>
            ) : null}
          </Block>
        </Show>
      </Block>
    </DomainPageFrame>
  );
}
