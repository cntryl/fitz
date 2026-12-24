import { Show } from "@askrjs/askr/control";
import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { currentRoute } from "@askrjs/askr/router";
import { Alert, Button, Block } from "@askrjs/themes/components";
import DomainHeader from "./domain-header";
import type { DomainHeaderProps } from "./domain-header";
import DomainPageFrame from "./domain-page-frame";
import { renderInventoryPager, useClearRefusedCursor, useShownPage } from "./inventory-paging";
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
import { renderUnansweredNote } from "./unanswered-note";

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
  /** Columns that depend on the rows are made from the page that is shown. */
  readonly metricColumns?:
    | readonly DomainResourceMetricColumn[]
    | ((shown: DomainResourceInventory) => readonly DomainResourceMetricColumn[]);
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

/** The resources of an area, or else the realms or areas below the scope. */
function renderInventoryTable({
  area,
  realm,
  searchValue,
  title,
  ...table
}: {
  readonly area?: string;
  readonly domain: DomainSegment;
  readonly emptyDescription: string;
  readonly inventory?: DomainResourceInventory;
  readonly metricColumns: readonly DomainResourceMetricColumn[];
  readonly paged: boolean;
  readonly realm?: string;
  readonly searchValue: string;
  readonly serverSearch: (text: string) => JSXElement;
  readonly title: string;
}) {
  if (hasText(area)) return <DomainResourceInventoryTable {...table} title={title} />;
  return (
    <DomainScopeInventoryTable
      {...table}
      onSearchChange={(value) => {
        setRouteSearchQuery(ROUTE_SEARCH_QUERY_PARAM, value);
      }}
      realm={realm}
      rows={scopeDomainResourceInventoryRows(domainResourceInventoryRows(table.inventory), {
        realm,
      })}
      searchValue={searchValue}
    />
  );
}

/** What stands in for a list that has not arrived yet. */
function renderFirstLoad(
  inventory: Readonly<DomainInventoryQuery<DomainResourceInventory>>,
  shown: boolean,
  loadingDescription: string,
  errorTitle: string,
  onRefresh: () => void,
) {
  return (
    <>
      <Show when={!shown && inventory.loading}>
        <QueryLoadingState layout="inventory" description={loadingDescription} />
      </Show>
      <Show when={!shown && inventory.error}>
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

function columnsFor(
  columns: NonNullable<DomainInventoryPageProps<DomainResourceInventory>["metricColumns"]>,
  shown: DomainResourceInventory | undefined,
) {
  if (typeof columns !== "function") return columns;
  return shown ? columns(shown) : [];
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
  const shown = useShownPage(inventory.data, [domain, realm, area], isPresent(inventory.error));
  useClearRefusedCursor(inventory.data?.refusedCursor);
  const paged = hasText(after) || hasText(shown?.nextAfter);
  const emptyText = pageEmptyText(after, emptyDescription);
  const serverSearch = (text: string) => (
    <InventorySearch area={area} cursor={searchCursor} domain={domain} realm={realm} text={text} />
  );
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

        {renderFirstLoad(inventory, Boolean(shown), loadingDescription, errorTitle, onRefresh)}
        {renderUnansweredNote(shown?.unanswered)}

        <Show when={shown}>
          <Block direction="column" gap="sm">
            <Show when={isRefreshing}>
              <QueryRefreshingState description={refreshingDescription} />
            </Show>
            {renderRefreshFailure(inventory.error, onRefresh)}
            {renderInventoryTable({
              domain,
              emptyDescription: emptyText,
              inventory: shown,
              metricColumns: columnsFor(metricColumns, shown),
              paged,
              realm,
              area,
              searchValue,
              serverSearch,
              title: tableTitle,
            })}
          </Block>
        </Show>

        {searchValue.trim()
          ? null
          : renderInventoryPager({
              after,
              headingId: `${domain}-inventory`,
              href: domainScopeHref(domain, { realm, area }),
              nextAfter: inventory.data?.nextAfter,
            })}
      </Block>
    </DomainPageFrame>
  );
}
