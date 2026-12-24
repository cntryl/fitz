import { For, Show } from "@askrjs/askr/control";
import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { Table, TableBody, TableCell, TableHead, TableHeaderCell, TableRow } from "@askrjs/ui";
import { hasText } from "@/shared/present";

export interface DataTableCellProps<Row> {
  column: DataTableColumn<Row>;
  row: Row;
  rowIndex: number;
  rowKey: string;
  selected: false;
}

export interface DataTableColumn<Row> {
  cellComponent: (props: DataTableCellProps<Row>) => JSXElement | null;
  header: JSXElement | string;
  id: string;
  /** Secondary columns give way to a folded detail line when the table is narrow. */
  priority?: "secondary";
  width?: number | string;
}

export interface DataTableProps<Row> {
  ariaLabel: string;
  class?: string;
  columns: readonly DataTableColumn<Row>[];
  dataHasMetrics?: boolean;
  getKey: (row: Row, index: number) => string | number;
  id?: string;
  onRowClick?: (row: Row, rowIndex: number, rowKey: string, event: MouseEvent) => void;
  rows: readonly Row[];
}

export default function DataTable<Row>({
  ariaLabel,
  class: className,
  columns,
  dataHasMetrics,
  getKey,
  id,
  onRowClick,
  rows,
}: DataTableProps<Row>) {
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
                      ? (event: MouseEvent) => {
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
