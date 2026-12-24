import { For, Show } from "@askrjs/askr/control";
import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { Table, TableBody, TableCell, TableHead, TableHeaderCell, TableRow } from "@askrjs/ui";
import { hasText } from "@/shared/present";

/** What a row click needs to know about its event. */
export type RowClickEvent = Readonly<Pick<MouseEvent, "defaultPrevented" | "target">>;

export interface DataTableCellProps<Row> {
  readonly column: DataTableColumn<Row>;
  readonly row: Row;
  readonly rowIndex: number;
  readonly rowKey: string;
  readonly selected: false;
}

export interface DataTableColumn<Row> {
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- a row may be any type, so it cannot be shown to be read-only.
  readonly cellComponent: (props: Readonly<DataTableCellProps<Row>>) => JSXElement | null;
  readonly header: JSXElement | string;
  readonly id: string;
  /** Secondary columns give way to a folded detail line when the table is narrow. */
  readonly priority?: "secondary";
  readonly width?: number | string;
}

export interface DataTableProps<Row> {
  readonly ariaLabel: string;
  readonly class?: string;
  readonly columns: readonly DataTableColumn<Row>[];
  readonly dataHasMetrics?: boolean;
  readonly getKey: (row: Row, index: number) => string | number;
  readonly id?: string;
  readonly onRowClick?: (row: Row, rowIndex: number, rowKey: string, event: RowClickEvent) => void;
  readonly rows: readonly Row[];
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- a row may be any type, so it cannot be shown to be read-only.
export default function DataTable<Row>({
  ariaLabel,
  class: className,
  columns,
  dataHasMetrics,
  getKey,
  id,
  onRowClick,
  rows,
}: Readonly<DataTableProps<Row>>) {
  const visibleRows = rows.length > 500 ? rows.slice(0, 500) : rows;

  return (
    <div
      class={`domain-table-wrap${hasText(className) ? ` ${className}` : ""}`}
      data-has-metrics={dataHasMetrics === true ? "true" : undefined}
    >
      <Table id={id} aria-label={ariaLabel}>
        <colgroup>
          <For each={columns} by={(column) => column.id} rowDeps={[]}>
            {(column) => (
              <col
                data-priority={column.priority}
                style={{
                  width: typeof column.width === "number" ? `${column.width}px` : column.width,
                }}
              />
            )}
          </For>
        </colgroup>
        <TableHead>
          <TableRow>
            <For each={columns} by={(column) => column.id} rowDeps={[]}>
              {(column) => (
                <TableHeaderCell data-column-id={column.id} data-priority={column.priority}>
                  {column.header}
                </TableHeaderCell>
              )}
            </For>
          </TableRow>
        </TableHead>
        <TableBody>
          <For each={visibleRows} by={getKey} rowDeps={[columns, getKey, onRowClick]}>
            {(row, rowIndex) => {
              const index = rowIndex();
              const rowKey = String(getKey(row, index));

              return (
                <TableRow
                  data-row-index={String(index)}
                  data-row-key={rowKey}
                  onClick={
                    onRowClick
                      ? (event: RowClickEvent) => {
                          onRowClick(row, index, rowKey, event);
                        }
                      : undefined
                  }
                >
                  <For each={columns} by={(column) => column.id} rowDeps={[row, index, rowKey]}>
                    {(column) => (
                      <TableCell data-column-id={column.id} data-priority={column.priority}>
                        {column.cellComponent({
                          column,
                          row,
                          rowIndex: index,
                          rowKey,
                          selected: false,
                        })}
                      </TableCell>
                    )}
                  </For>
                </TableRow>
              );
            }}
          </For>
        </TableBody>
      </Table>
      <Show when={rows.length > visibleRows.length}>
        <p class="domain-table-limit-notice" role="status">
          Showing the first {visibleRows.length} of {rows.length} rows. Refine the current scope or
          filter to inspect later rows.
        </p>
      </Show>
    </div>
  );
}
