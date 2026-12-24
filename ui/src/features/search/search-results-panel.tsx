import { For, Show } from "@askrjs/askr/control";
import { Link } from "@askrjs/askr/router";
import { Button, Block } from "@askrjs/themes/components";
import {
  Badge,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@askrjs/themes/components";
import DataTable, { type DataTableColumn } from "@/components/shared/data-table";
import {
  QueryEmptyState,
  QueryErrorState,
  QueryLoadingState,
} from "@/components/shared/query-state";
import { formatFitzRoute, pathWithRouteFamily } from "@/shared/navigation/domains";
import type { AdminSearchResult, AdminSearchResults } from "./search-models";
import SearchPager, { type SearchPageHandler } from "./search-pager";
import { describeSearch } from "./search-status";
import { hasText } from "@/shared/present";

export interface SearchResultsPanelProps {
  readonly cursor?: string;
  readonly onPage: SearchPageHandler;
  readonly error?: unknown;
  readonly loading?: boolean;
  readonly onRetry: () => void;
  readonly routeFamilyId: string;
  readonly routeFamilyLabel: string;
  readonly search?: AdminSearchResults | null;
}

function titleCase(value: string) {
  return value
    .split(/[-_\s]+/u)
    .filter(Boolean)
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join(" ");
}

function routeText(result: AdminSearchResult) {
  const hasDomainRoute = [result.realm, result.area, result.resource, result.operation].some(
    (part) => hasText(part),
  );

  if (hasDomainRoute) return formatFitzRoute(result.domain, result);
  if (hasText(result.routeFamily)) return `Route Family ${result.routeFamily}`;
  return "Broker";
}

function resultHref(result: AdminSearchResult, selectedRouteFamilyId: string) {
  const target = new URL(result.href, "http://fitz.local");
  const family = hasText(result.routeFamily) ? result.routeFamily : selectedRouteFamilyId;

  return `${pathWithRouteFamily(target.pathname, family)}${target.search}${target.hash}`;
}

function searchColumns(
  selectedRouteFamilyId: string,
): readonly DataTableColumn<AdminSearchResult>[] {
  return [
    {
      id: "result",
      header: "Result",
      width: "28%",
      cellComponent: ({ row }) => (
        <Block direction="column" gap="xs">
          <strong class="domain-table-cell-truncate" title={row.title}>
            {row.title}
          </strong>
          <span class="domain-muted">
            {titleCase(row.domain)} · {titleCase(row.kind)}
          </span>
        </Block>
      ),
    },
    {
      id: "route",
      header: "Route",
      width: "27%",
      cellComponent: ({ row }) => (
        <span class="domain-table-cell-truncate" title={routeText(row)}>
          {[routeText(row), row.routeFamily].find((text) => hasText(text)) ?? "Broker"}
        </span>
      ),
    },
    {
      id: "summary",
      header: "Summary",
      width: "37%",
      cellComponent: ({ row }) => (
        <span class="domain-table-cell-truncate" title={row.summary}>
          {row.summary}
        </span>
      ),
    },
    {
      id: "action",
      header: "Action",
      width: "8%",
      cellComponent: ({ row }) => (
        <Link class="text-link" href={resultHref(row, selectedRouteFamilyId)}>
          Open
        </Link>
      ),
    },
  ];
}

export default function SearchResultsPanel({
  cursor,
  onPage,
  error,
  loading = false,
  onRetry,
  routeFamilyId,
  routeFamilyLabel,
  search,
}: SearchResultsPanelProps) {
  const results = search?.results ?? [];
  const status = search ? describeSearch(search) : null;
  const description = search
    ? `${search.total} result${search.total === 1 ? "" : "s"} shown for "${search.id ?? search.query}" in ${routeFamilyLabel}.`
    : `Searching ${routeFamilyLabel}.`;

  return (
    <Card padding="sm" variant="default">
      <CardHeader>
        <Block direction="row" justify="between" align="start" gap="sm" wrap={true}>
          <Block direction="column" gap="xs">
            <CardTitle titleAs="h2">Search results</CardTitle>
            <CardDescription>{description}</CardDescription>
          </Block>
          <Block direction="row" gap="xs" align="center" wrap={true}>
            <Show when={search?.truncated}>
              <Badge variant="warning">Incomplete</Badge>
            </Show>
            <Button type="button" variant="outline" size="sm" onPress={onRetry}>
              Refresh
            </Button>
          </Block>
        </Block>
      </CardHeader>
      <CardContent>
        <Show when={loading && !search}>
          <QueryLoadingState description="Searching admin state..." />
        </Show>
        <Show when={!search && error}>
          <QueryErrorState title="Unable to search admin state" error={error} onRetry={onRetry} />
        </Show>
        <For each={status?.notes ?? []} by={(note) => note}>
          {(note) => <p class="domain-muted">{note}</p>}
        </For>
        <Show when={status && results.length === 0}>
          <QueryEmptyState
            title={status?.emptyTitle ?? ""}
            description={
              hasText(search?.id)
                ? "An id matches exactly. Ready and delayed Queue messages are not found by id."
                : "Search matches from the start of realm/area/resource, and is case-sensitive. To find a session, message, correlation or transaction id, or a lease owner, use Exact ID."
            }
          />
        </Show>
        <Show when={results.length > 0}>
          <Block direction="column" gap="sm">
            <DataTable<AdminSearchResult>
              ariaLabel="Admin search results"
              columns={searchColumns(routeFamilyId)}
              rows={results}
              getKey={(row) => row.id}
            />
            <div class="search-match-strip" aria-label="Matched search fields">
              <For each={results.slice(0, 8)} by={(result) => result.id}>
                {(result) => (
                  <span class="search-match-chip">
                    {result.title}
                    {result.matchedFields.length > 0 ? ` · ${result.matchedFields.join(", ")}` : ""}
                  </span>
                )}
              </For>
            </div>
          </Block>
        </Show>
        <SearchPager cursor={cursor} onPage={onPage} search={search} />
      </CardContent>
    </Card>
  );
}
