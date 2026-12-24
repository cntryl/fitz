import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { currentRoute, navigate, updateRouteQuery } from "@askrjs/askr/router";
import DomainDrilldownTable, { type DomainDrilldownMetricColumn } from "./domain-drilldown-table";
import { SEARCH_CURSOR_QUERY_PARAM } from "./inventory-search";
import type { DomainMetricRow } from "./domain-inventory-rollup";
import type { ResourceInventoryResource } from "@/features/resource/resource-models";
import {
  domainResourceHref,
  formatFitzRoute,
  type DomainSegment,
} from "@/shared/navigation/domains";
import { routeNames } from "@/shared/navigation/route-names";
import type { Unanswered } from "@/shared/unanswered";

export interface DomainResourceInventoryArea {
  readonly area: string;
  readonly resourceEntries?: readonly ResourceInventoryResource[];
  readonly resources: readonly string[];
}

export interface DomainResourceInventoryRealm {
  readonly areas: readonly DomainResourceInventoryArea[];
  readonly realm: string;
}

export interface DomainResourceInventory {
  readonly unanswered?: Unanswered;
  readonly nextAfter?: string;
  /** The cursor that the broker refused; these rows are the first page. */
  readonly refusedCursor?: string;
  readonly realms: readonly DomainResourceInventoryRealm[];
}

export interface DomainResourceInventoryRow extends ResourceInventoryResource {
  readonly area: string;
  readonly realm: string;
}

/**
 * Columns read only metric fields, so the same definition renders a resource row,
 * a realm rollup, and an area rollup without change.
 */
export type DomainResourceMetricColumn = DomainDrilldownMetricColumn<DomainMetricRow>;

export const ROUTE_SEARCH_QUERY_PARAM = "routeSearch";

export interface DomainResourceInventoryScope {
  readonly area?: string;
  readonly realm?: string;
}

export interface DomainResourceInventoryTableProps {
  readonly serverSearch?: (text: string) => JSXElement;
  readonly domain: DomainSegment;
  readonly emptyDescription: string;
  readonly inventory?: DomainResourceInventory | null;
  readonly metricColumns?: readonly DomainResourceMetricColumn[];
  /** More names are on other pages. */
  readonly paged?: boolean;
  readonly routeSearchParam?: string;
  readonly scope?: DomainResourceInventoryScope;
  readonly title: string;
}

export interface PureDomainResourceInventoryTableProps {
  readonly serverSearch?: (text: string) => JSXElement;
  readonly domain: DomainSegment;
  readonly emptyDescription: string;
  readonly metricColumns?: readonly DomainResourceMetricColumn[];
  readonly onRowOpen: (row: DomainResourceInventoryRow) => void;
  readonly onSearchChange: (value: string) => void;
  readonly paged?: boolean;
  readonly rowHref: (row: DomainResourceInventoryRow) => string;
  readonly rows: readonly DomainResourceInventoryRow[];
  readonly searchValue: string;
  readonly title: string;
}

export function domainResourceInventoryRows(
  inventory: DomainResourceInventory | null | undefined,
): DomainResourceInventoryRow[] {
  return (
    inventory?.realms.flatMap((realm) =>
      realm.areas.flatMap((area) => {
        const entries = area.resourceEntries;
        const resourceEntries =
          entries && entries.length > 0
            ? entries
            : area.resources.map((resource) => ({ resource }));

        return resourceEntries.map((resource) =>
          Object.assign({ area: area.area, realm: realm.realm }, resource),
        );
      }),
    ) ?? []
  );
}

export function scopeDomainResourceInventoryRows(
  rows: readonly DomainResourceInventoryRow[],
  scope: DomainResourceInventoryScope,
) {
  if (scope.realm === undefined && scope.area === undefined) return rows;
  return rows.filter(
    (row) =>
      (scope.realm === undefined || row.realm === scope.realm) &&
      (scope.area === undefined || row.area === scope.area),
  );
}

export function setRouteSearchQuery(routeSearchParam: string, value: string) {
  updateRouteQuery(
    (params) => {
      if (value.trim().length === 0) {
        params.delete(routeSearchParam);
      } else {
        params.set(routeSearchParam, value);
      }
      // The list that a cleared search uncovers starts at its first page.
      if (value.trim().length === 0) params.delete("after");
      // A cursor only continues the search that it came from.
      params.delete(SEARCH_CURSOR_QUERY_PARAM);
    },
    { history: "replace" },
  );
}

export function routeSearchText(domain: DomainSegment, row: DomainResourceInventoryRow) {
  return [formatFitzRoute(domain, row), row.realm, row.area, row.resource, row.operation]
    .filter((part): part is string => typeof part === "string" && part.length > 0)
    .join(" ");
}

export function PureDomainResourceInventoryTable({
  domain,
  emptyDescription,
  metricColumns = [],
  onRowOpen,
  onSearchChange,
  paged,
  rowHref,
  rows,
  searchValue,
  serverSearch,
  title,
}: PureDomainResourceInventoryTableProps) {
  return (
    <DomainDrilldownTable<DomainResourceInventoryRow>
      emptyDescription={emptyDescription}
      id={`${domain}-inventory`}
      metricColumns={metricColumns}
      onRowOpen={onRowOpen}
      onSearchChange={onSearchChange}
      paged={paged}
      primaryHeader="Route"
      primaryText={(row) =>
        formatFitzRoute(domain, domain === "schedule" ? { ...row, operation: undefined } : row)
      }
      rowHref={rowHref}
      rowKey={(row) => JSON.stringify([row.realm, row.area, row.resource, row.operation])}
      rows={rows}
      searchLabel={`Search ${title}`}
      searchText={(row) => routeSearchText(domain, row)}
      searchValue={searchValue}
      serverSearch={serverSearch}
      title={title}
    />
  );
}

export default function DomainResourceInventoryTable({
  domain,
  emptyDescription,
  inventory,
  metricColumns = [],
  paged,
  routeSearchParam = ROUTE_SEARCH_QUERY_PARAM,
  scope,
  serverSearch,
  title,
}: DomainResourceInventoryTableProps) {
  const route = currentRoute();
  const searchQuery = route.query.get(routeSearchParam) ?? "";
  const routeScope = scope ?? routeNames(route);
  const rows = scopeDomainResourceInventoryRows(domainResourceInventoryRows(inventory), routeScope);
  const resourceHref = (row: DomainResourceInventoryRow) => domainResourceHref(domain, row);

  return (
    <PureDomainResourceInventoryTable
      domain={domain}
      emptyDescription={emptyDescription}
      metricColumns={metricColumns}
      paged={paged}
      onRowOpen={(row) => {
        navigate(resourceHref(row));
      }}
      onSearchChange={(value) => {
        setRouteSearchQuery(routeSearchParam, value);
      }}
      rowHref={resourceHref}
      rows={rows}
      searchValue={searchQuery}
      serverSearch={serverSearch}
      title={title}
    />
  );
}
