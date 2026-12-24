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

/** The header badge, only when the list is not simply live. */
function inventoryFreshness(
  inventory: Readonly<DomainInventoryQuery<DomainResourceInventory>>,
  refreshing: boolean,
) {
  const freshness = refreshing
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
  return freshness && freshness !== "Live"
    ? {
        label: freshness,
        tone:
          freshness === "Refreshing" || freshness === "Loading"
            ? ("info" as const)
            : ("warning" as const),
      }
    : undefined;
}

/** A later page can be empty because its names have gone since it was linked. */
function pageEmptyText(after: string | null, emptyDescription: string) {
  return hasText(after)
    ? "Nothing is left on this page. Go back to the first page."
    : emptyDescription;
}

/** The way on to the next page of names, and back to the first one. */
function renderPager(
  after: string | null,
  nextAfter: string | undefined,
  searchValue: string,
  href: string,
) {
  if (searchValue.trim()) return null;
  return (
    <Block direction="row" gap="sm">
      {hasText(after) ? (
        <Button
          variant="outline"
          onPress={() => {
            navigate(href);
          }}
        >
          First page
        </Button>
      ) : null}
      {hasText(nextAfter) ? (
        <Button
          variant="outline"
          onPress={() => {
            navigate(`${href}?${new URLSearchParams({ after: nextAfter })}`);
          }}
        >
          Next page
        </Button>
      ) : null}
    </Block>
  );
}

/** What stands in for a list that has not arrived yet. */
function renderFirstLoad(
  inventory: Readonly<DomainInventoryQuery<DomainResourceInventory>>,
  loadingDescription: string,
  errorTitle: string,
  onRefresh: () => void,
) {
  return (
    <>
      <Show when={!inventory.data && inventory.loading}>
        <QueryLoadingState layout="inventory" description={loadingDescription} />
      </Show>
      <Show when={!inventory.data && inventory.error}>
        <QueryErrorState title={errorTitle} error={inventory.error} onRetry={onRefresh} />
      </Show>
    </>
  );
}

function renderRefreshFailure(error: unknown, onRefresh: () => void) {
  return (
    <Show when={error}>
      <Alert
        variant="warning"
        title="Refresh failed"
        description={`Showing the last available snapshot. ${formatUnknownError(error)}`}
        actions={
          <Button variant="outline" onPress={onRefresh}>
            Retry
          </Button>
        }
      />
    </Show>
  );
}

/** A realm or area page is named after its scope. */
function inventoryHeading(
  domain: DomainSegment,
  { realm, area }: { readonly realm?: string; readonly area?: string },
  whole: { readonly eyebrow: string; readonly title: string },
) {
  if (hasText(area)) return { eyebrow: `${domainTitleForSegment(domain)} area`, title: area };
  if (hasText(realm)) return { eyebrow: `${domainTitleForSegment(domain)} realm`, title: realm };
  return whole;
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
  const after = route.query.get("after");
  const emptyText = pageEmptyText(after, emptyDescription);
  const serverSearch = (text: string) => (
    <InventorySearch area={area} cursor={searchCursor} domain={domain} realm={realm} text={text} />
  );
  const scopedRows = area
    ? []
    : scopeDomainResourceInventoryRows(domainResourceInventoryRows(inventory.data), { realm });
  const heading = inventoryHeading(domain, { realm, area }, { eyebrow, title });
  const onRefresh = () => void inventory.refresh();
  const isRefreshing = refreshing ?? inventory.refreshing;
  const hasScopedInventory = Boolean(realm || area);
  const freshnessBadge = inventoryFreshness(inventory, isRefreshing === true);

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow={heading.eyebrow}
          title={heading.title}
          freshness={freshnessBadge}
          primaryAction={{
            busy: isRefreshing,
            disabled: isRefreshing,
            label: refreshLabel,
            onPress: onRefresh,
          }}
          status={hasScopedInventory ? undefined : status}
        />

        {renderFirstLoad(inventory, loadingDescription, errorTitle, onRefresh)}

        <Show when={inventory.data}>
          <Block direction="column" gap="sm">
            <Show when={isRefreshing}>
              <QueryRefreshingState description={refreshingDescription} />
            </Show>
            {renderRefreshFailure(inventory.error, onRefresh)}
            <Show
              when={area}
              fallback={
                <DomainScopeInventoryTable
                  domain={domain}
                  emptyDescription={emptyText}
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
                emptyDescription={emptyText}
                inventory={inventory.data}
                metricColumns={metricColumns}
                serverSearch={serverSearch}
                title={tableTitle}
              />
            </Show>
          </Block>
        </Show>

        {renderPager(
          after,
          inventory.data?.nextAfter,
          searchValue,
          domainScopeHref(domain, { realm, area }),
        )}
      </Block>
    </DomainPageFrame>
  );
}
