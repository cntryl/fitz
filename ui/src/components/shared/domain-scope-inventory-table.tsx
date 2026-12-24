import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { navigate } from "@askrjs/askr/router";
import DomainDrilldownTable from "./domain-drilldown-table";
import { areaRollupRows, realmRollupRows, type DomainScopeRow } from "./domain-inventory-rollup";
import type {
  DomainResourceInventory,
  DomainResourceInventoryRow,
  DomainResourceMetricColumn,
} from "./domain-resource-inventory-table";
import { domainScopeHref, formatFitzRoute, type DomainSegment } from "@/shared/navigation/domains";

export interface DomainScopeInventoryTableProps {
  readonly domain: DomainSegment;
  readonly emptyDescription: string;
  readonly metricColumns?: readonly DomainResourceMetricColumn[];
  readonly inventory?: DomainResourceInventory | null;
  readonly onSearchChange: (value: string) => void;
  readonly paged?: boolean;
  readonly realm?: string;
  readonly rows: readonly DomainResourceInventoryRow[];
  readonly searchValue: string;
  readonly serverSearch?: (text: string) => JSXElement;
}

export default function DomainScopeInventoryTable({
  domain,
  emptyDescription,
  metricColumns = [],
  inventory,
  onSearchChange,
  paged,
  realm,
  rows,
  searchValue,
  serverSearch,
}: DomainScopeInventoryTableProps) {
  const showingAreas = realm !== undefined;
  const realmInventory = inventory?.realms.find((entry) => entry.realm === realm);
  const scopeRows = showingAreas
    ? areaRollupRows(rows, realmInventory?.areas, realm)
    : realmRollupRows(rows, inventory?.realms);
  const scopeHref = (row: DomainScopeRow) =>
    domainScopeHref(domain, { area: row.area, realm: row.realm });

  return (
    <DomainDrilldownTable<DomainScopeRow>
      emptyDescription={emptyDescription}
      id={`${domain}-inventory`}
      metricColumns={rows.length > 0 ? metricColumns : []}
      onRowOpen={(row) => {
        navigate(scopeHref(row));
      }}
      onSearchChange={onSearchChange}
      paged={paged}
      primaryHeader="Route"
      primaryText={(row) => formatFitzRoute(domain, { area: row.area, realm: row.realm })}
      rowHref={scopeHref}
      rowKey={scopeHref}
      rows={scopeRows}
      searchLabel={showingAreas ? "Search areas" : "Search realms"}
      searchValue={searchValue}
      serverSearch={serverSearch}
      title={showingAreas ? "Areas" : "Realms"}
    />
  );
}
