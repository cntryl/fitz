import { state } from "@askrjs/askr";
import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { Link } from "@askrjs/askr/router";
import { ArrowDownIcon, ArrowUpDownIcon, ArrowUpIcon, SearchIcon, XIcon } from "@askrjs/lucide";
import { Input } from "@askrjs/ui";
import { Button, Text } from "@askrjs/themes/components";
import DataTable, { type DataTableColumn } from "./data-table";
import { QueryCompactEmptyState } from "./query-state";
import { formatNumber } from "@/shared/format";
import { inputValue } from "@/shared/form-events";
import type { RowClickEvent } from "./data-table";

export type DomainDrilldownSortDirection = "asc" | "desc";

export interface DomainDrilldownSortState {
  readonly columnId: string;
  readonly direction: DomainDrilldownSortDirection;
}

export interface DomainDrilldownMetricColumn<Row> {
  readonly cell: (row: Row) => unknown;
  readonly header: string;
  readonly id: string;
  /** Secondary metrics fold into the route cell instead of forcing sideways scroll. */
  readonly priority?: "secondary";
  /**
   * How a rollup row aggregates this column when it is not a sum: "worst" shows
   * the worst child, "earliest" the soonest. Mirrors the aggregation in
   * domain-inventory-rollup.ts.
   */
  readonly rollup?: "worst" | "earliest";
  readonly sortValue?: (row: Row) => number | null | undefined;
  readonly title?: (row: Row) => string | undefined;
  readonly width?: string;
}

export interface DomainDrilldownTableProps<Row> {
  readonly emptyDescription: string;
  readonly id: string;
  readonly metricColumns?: readonly DomainDrilldownMetricColumn<Row>[];
  readonly onRowOpen: (row: Row) => void;
  readonly onSearchChange?: (value: string) => void;
  /** More rows are on other pages, so a sort orders only these. */
  readonly paged?: boolean;
  readonly primaryHeader: string;
  readonly primaryText: (row: Row) => string;
  readonly primaryWidth?: string;
  readonly rowHref: (row: Row) => string;
  readonly rowKey: (row: Row) => string;
  readonly rows: readonly Row[];
  readonly searchLabel?: string;
  readonly searchText?: (row: Row) => string;
  readonly searchValue?: string;
  /** Answers the search box from the server, in place of filtering `rows`. */
  readonly serverSearch?: (text: string) => JSXElement;
  readonly title: string;
}

export function DomainDrilldownMetricText(props: {
  readonly children: unknown;
  readonly title?: string;
}) {
  return (
    <Text
      as="span"
      class="domain-resource-metric"
      font="mono"
      numeric="tabular"
      size="sm"
      title={props.title}
      weight="medium"
    >
      {props.children}
    </Text>
  );
}

export function filterDrilldownRows<Row>(
  rows: readonly Row[],
  searchValue: string,
  searchText: (row: Row) => string,
) {
  const filter = searchValue.trim().toLowerCase();

  return filter.length === 0
    ? rows
    : rows.filter((row) => searchText(row).toLowerCase().includes(filter));
}

function metricSortValue<Row>(column: DomainDrilldownMetricColumn<Row>, row: Row) {
  const value = column.sortValue?.(row);

  return value === undefined || value === null || !Number.isFinite(value) ? null : value;
}

export function sortDrilldownRows<Row>(
  rows: readonly Row[],
  metricColumns: readonly DomainDrilldownMetricColumn<Row>[],
  sort: DomainDrilldownSortState | null,
) {
  if (!sort) {
    return rows;
  }

  const column = metricColumns.find(
    (metricColumn) => metricColumn.id === sort.columnId && metricColumn.sortValue !== undefined,
  );

  if (!column) {
    return rows;
  }

  const entries = rows.map((row, index) => ({ index, row, value: metricSortValue(column, row) }));

  return entries
    .toSorted((first, second) => {
      if (first.value === null && second.value === null) {
        return first.index - second.index;
      }

      if (first.value === null) {
        return 1;
      }

      if (second.value === null) {
        return -1;
      }

      const comparison = first.value - second.value;
      return sort.direction === "asc" ? comparison : -comparison;
    })
    .map((entry) => entry.row);
}

/** Offers a line break after each `/` so routes wrap between segments, not mid-word. */
function routeWithBreaks(label: string) {
  return label
    .split(/(?<=\/)/u)
    .flatMap((segment, index) => (index === 0 ? [segment] : [<wbr />, segment]));
}

/** Only primitive cells can fold into text; a cell rendering markup stays column-only. */
function foldedMetricText<Row>(columns: readonly DomainDrilldownMetricColumn<Row>[], row: Row) {
  return columns
    .map((column) => ({ header: column.header, value: column.cell(row) }))
    .flatMap(({ header, value }) =>
      typeof value === "string" || typeof value === "number" ? [`${header} ${value}`] : [],
    )
    .join(" · ");
}

function shouldIgnoreRowClick(event: RowClickEvent) {
  if (event.defaultPrevented) return true;
  const target = event.target;
  return target instanceof Element && target.closest("a,button,input,select,textarea") !== null;
}

function sortHeader<Row>(
  column: Readonly<DomainDrilldownMetricColumn<Row>>,
  currentSort: DomainDrilldownSortState | null,
  onSort: (next: DomainDrilldownSortState) => void,
  describedBy: string | undefined,
) {
  if (!column.sortValue) {
    return column.header;
  }

  const active = currentSort?.columnId === column.id;
  const nextDirection: DomainDrilldownSortDirection =
    active && currentSort.direction === "desc" ? "asc" : "desc";
  const directionLabel = active
    ? currentSort.direction === "desc"
      ? "descending"
      : "ascending"
    : "not sorted";
  const SortIcon = active
    ? currentSort.direction === "desc"
      ? ArrowDownIcon
      : ArrowUpIcon
    : ArrowUpDownIcon;

  return (
    <button
      type="button"
      class="domain-sort-button"
      aria-describedby={describedBy}
      aria-label={`Sort by ${column.header}, ${directionLabel}`}
      title={`Sort by ${column.header}`}
      onClick={() => {
        onSort({ columnId: column.id, direction: nextDirection });
      }}
    >
      <span>{column.header}</span>
      <SortIcon class="domain-sort-indicator" size={14} aria-hidden="true" />
    </button>
  );
}
interface SearchToolbar {
  readonly inputId: string;
  readonly resultsId: string;
  readonly label: string;
  readonly value: string;
  readonly placeholder: string;
  readonly canClear: boolean;
  readonly onSearchChange: ((value: string) => void) | undefined;
}

function renderSearchToolbar({
  inputId,
  resultsId,
  label,
  value,
  placeholder,
  canClear,
  onSearchChange,
}: SearchToolbar) {
  return (
    <div class="domain-inventory-toolbar">
      <div class="domain-inventory-search-shell">
        <SearchIcon class="domain-inventory-search-icon" size={16} aria-hidden="true" />
        <Input
          id={inputId}
          aria-label={label}
          aria-controls={resultsId}
          class="domain-inventory-search"
          type="search"
          value={value}
          onInput={(event: Readonly<Event>) => onSearchChange?.(inputValue(event))}
          placeholder={placeholder}
        />
      </div>
      {canClear ? (
        <Button
          variant="ghost"
          onPress={() => {
            onSearchChange?.("");
            queueMicrotask(() => document.querySelector<HTMLElement>(`#${inputId}`)?.focus());
          }}
        >
          <XIcon size={16} aria-hidden="true" />
          Clear search
        </Button>
      ) : null}
    </div>
  );
}

function drilldownColumns<Row>(
  {
    primaryHeader,
    primaryText,
    primaryWidth,
    rowHref,
    metricColumns,
  }: Readonly<
    Pick<
      DomainDrilldownTableProps<Row>,
      "primaryHeader" | "primaryText" | "primaryWidth" | "rowHref"
    > & { metricColumns: readonly DomainDrilldownMetricColumn<Row>[] }
  >,
  currentSort: DomainDrilldownSortState | null,
  onSort: (next: DomainDrilldownSortState) => void,
  sortNoteId: string | undefined,
): readonly DataTableColumn<Row>[] {
  const hasMetrics = metricColumns.length > 0;
  const secondaryColumns = metricColumns.filter((column) => column.priority === "secondary");

  return [
    {
      id: "route",
      header: primaryHeader,
      width: primaryWidth ?? (hasMetrics ? "28%" : "100%"),
      cellComponent: ({ row }) => {
        const label = primaryText(row);

        return (
          <>
            <Link class="domain-link-cell" href={rowHref(row)} title={label}>
              {routeWithBreaks(label)}
            </Link>
            {secondaryColumns.length > 0 ? (
              <span class="domain-row-detail">{foldedMetricText(secondaryColumns, row)}</span>
            ) : null}
          </>
        );
      },
    },
    ...metricColumns.map((column): DataTableColumn<Row> => ({
      id: column.id,
      header: sortHeader(column, currentSort, onSort, sortNoteId),
      priority: column.priority,
      width: column.width,
      cellComponent: ({ row }) => (
        <DomainDrilldownMetricText title={column.title?.(row)}>
          {column.cell(row)}
        </DomainDrilldownMetricText>
      ),
    })),
  ];
}

/** Said where the sort buttons are, and read out when a sort is chosen. */
function sortNote(sort: DomainDrilldownSortState | null) {
  return sort ? "Sorted within this page" : "Sorting covers this page only";
}

export default function DomainDrilldownTable<Row>({
  emptyDescription,
  id,
  metricColumns = [],
  onRowOpen,
  onSearchChange,
  paged = false,
  primaryHeader,
  primaryText,
  primaryWidth,
  rowHref,
  rowKey,
  rows: allRows,
  searchLabel,
  searchText,
  searchValue = "",
  serverSearch,
  title,
}: DomainDrilldownTableProps<Row>) {
  const [sortState, setSortState] = state<DomainDrilldownSortState | null>(null);
  const currentSort = sortState();
  const searchable = Boolean(onSearchChange);
  const rowText = searchText ?? primaryText;
  const routeFilter = searchValue.trim().toLowerCase();
  const answered = serverSearch && routeFilter ? serverSearch(searchValue.trim()) : null;
  const filteredRows =
    searchable && !serverSearch ? filterDrilldownRows(allRows, searchValue, rowText) : allRows;
  const rows = sortDrilldownRows(filteredRows, metricColumns, currentSort);
  const hasMetrics = metricColumns.length > 0;
  const searchInputId = `${id}-search`;
  const tableId = `${id}-table`;
  // Stays when the table gives way to an empty state or a search answer.
  const resultsId = `${id}-results`;
  const sortNoteId = `${id}-sort-note`;
  const partialSort = paged && !answered && metricColumns.some((column) => column.sortValue);

  const columns = drilldownColumns<Row>(
    { primaryHeader, primaryText, primaryWidth, rowHref, metricColumns },
    currentSort,
    setSortState,
    partialSort ? sortNoteId : undefined,
  );

  return (
    <section class="domain-section domain-resource-inventory" aria-labelledby={id}>
      <div class="domain-section-header">
        <div>
          <h2 id={id} tabIndex={-1}>
            {title}
          </h2>
        </div>
        <span id={sortNoteId} class="domain-muted" role="status">
          {partialSort ? sortNote(currentSort) : ""}
        </span>
        {routeFilter && !serverSearch ? (
          <span role="status" aria-live="polite" aria-atomic="true">
            {formatNumber(filteredRows.length)} of {formatNumber(allRows.length)} routes match
          </span>
        ) : null}
      </div>

      {searchable
        ? renderSearchToolbar({
            inputId: searchInputId,
            resultsId,
            label: searchLabel ?? `Search ${title}`,
            value: searchValue,
            placeholder: serverSearch ? "Name starts with" : "Search routes",
            canClear: routeFilter !== "",
            onSearchChange,
          })
        : null}

      <div id={resultsId} class="domain-inventory-results">
        {answered ??
          (allRows.length === 0 ? (
            <QueryCompactEmptyState description={emptyDescription} />
          ) : rows.length === 0 ? (
            <QueryCompactEmptyState description="No routes match the current search. Clear filters to show all routes." />
          ) : (
            <DataTable<Row>
              id={tableId}
              ariaLabel={title}
              class="domain-resource-data-table"
              dataHasMetrics={hasMetrics}
              columns={columns}
              getKey={rowKey}
              onRowClick={(row, _rowIndex, _rowKey, event) => {
                if (!shouldIgnoreRowClick(event)) {
                  onRowOpen(row);
                }
              }}
              rows={rows}
            />
          ))}
      </div>
    </section>
  );
}
