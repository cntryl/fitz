import { state } from "@askrjs/askr";
import { Show } from "@askrjs/askr/control";
import { invalidate } from "@askrjs/askr/data";
import { currentRoute, onRouteChange, updateRouteQuery } from "@askrjs/askr/router";
import { Input, Label } from "@askrjs/ui";
import { Button, Block } from "@askrjs/themes/components";
import DomainHeader from "@/components/shared/domain-header";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import { QueryErrorState, QueryLoadingState } from "@/components/shared/query-state";
import BrokerIncident from "@/features/diagnostics/broker-incident";
import {
  BROKER_INCIDENT_KEY,
  BROKER_LANES_KEY,
} from "@/features/diagnostics/broker-incident-query";
import DiagnosticsConsole from "@/features/diagnostics/diagnostics-console";
import { createMetricsOverviewQuery } from "@/features/metrics/metrics-query";
import type { AdminSearchDomain } from "@/features/search/search-models";
import type { SearchPageHandler } from "@/features/search/search-pager";
import { createAdminSearchQuery } from "@/features/search/search-query";
import SearchResultsPanel from "@/features/search/search-results-panel";
import { createSystemOverviewQuery } from "@/features/system/system-query";
import { createMessagingTopologyQuery } from "@/features/topology/topology-query";
import { formatRelativeTime } from "@/shared/format";
import { useOperatorScope } from "@/shared/operator-scope";
import { isPresent } from "@/shared/present";
import { inputValue, inputChecked } from "@/shared/form-events";
import type { DeepReadonly } from "@/shared/types";
import { renderUnansweredNote } from "@/components/shared/unanswered-note";

function DiagnosticsSearchResults({
  byId,
  cursor,
  domain,
  onPage,
  query,
  routeFamilyId,
  routeFamilyLabel,
}: {
  readonly byId: boolean;
  readonly cursor?: string;
  readonly domain?: AdminSearchDomain;
  readonly onPage: SearchPageHandler;
  readonly query: string;
  readonly routeFamilyId: string;
  readonly routeFamilyLabel: string;
}) {
  const search = createAdminSearchQuery({
    cursor,
    domain,
    id: byId ? query : undefined,
    limit: 20,
    query: byId ? "" : query,
    routeFamily: routeFamilyId,
  });

  return (
    <div data-diagnostics-search-results>
      <SearchResultsPanel
        cursor={cursor}
        onPage={onPage}
        error={search.error}
        loading={search.loading}
        onRetry={() => void search.refresh()}
        routeFamilyId={routeFamilyId}
        routeFamilyLabel={routeFamilyLabel}
        search={search.data}
      />
    </div>
  );
}

function openSearchPage(domain?: AdminSearchDomain, cursor?: string) {
  updateRouteQuery(
    { searchCursor: cursor ?? null, searchDomain: domain ?? null },
    { history: "push" },
  );
}

function diagnosticsStatus({
  fetchedAt,
  family,
  refreshing,
  partial,
  stale,
  failed,
}: {
  readonly fetchedAt: string | undefined;
  readonly family: string;
  readonly refreshing: boolean;
  readonly partial: boolean;
  readonly stale: boolean;
  readonly failed: boolean;
}) {
  const loaded = fetchedAt !== undefined;
  const detail = loaded
    ? `Snapshot ${formatRelativeTime(fetchedAt)} for ${family}.`
    : `Loading diagnostics for ${family}.`;

  if (refreshing) return { detail, label: "Refreshing", tone: "info" as const };
  if (partial) return { detail, label: "Partial", tone: "warning" as const };
  // A failed read also counts as stale: only data that is there can be old.
  if (loaded && stale) return { detail, label: "Stale", tone: "warning" as const };
  if (loaded) return { detail, label: "Live", tone: "success" as const };
  if (failed) return { detail, label: "Unavailable", tone: "danger" as const };
  return { detail, label: "Loading", tone: "info" as const };
}

interface DiagnosticsSearchForm {
  readonly draft: () => string;
  readonly setDraft: (value: string) => void;
  readonly byId: () => boolean;
  readonly setById: (value: boolean) => void;
  readonly canClear: boolean;
  readonly submit: (event: Readonly<Event>) => void;
  readonly clear: () => void;
}

function renderSearchForm(form: DiagnosticsSearchForm) {
  return (
    <section class="domain-section" aria-label="Search diagnostics">
      <div class="domain-section-header">
        <div>
          <h2>Search admin state</h2>
          <p>
            Find names in the selected Route Family by the start of realm/area/resource, and
            sessions by the start of their id.
          </p>
        </div>
      </div>
      <form role="search" onSubmit={form.submit}>
        <Block direction="row" align="end" gap="xs" wrap={true}>
          <div class="auth-field">
            <Label for="diagnostics-query">Search</Label>
            <Input
              id="diagnostics-query"
              aria-label="Search diagnostics"
              name="diagnostics-query"
              type="search"
              value={form.draft}
              onInput={(event: Readonly<Event>) => {
                form.setDraft(inputValue(event));
              }}
            />
          </div>
          <label class="domain-muted">
            <input
              type="checkbox"
              checked={form.byId}
              onChange={(event: Readonly<Event>) => {
                form.setById(inputChecked(event));
              }}
            />{" "}
            Exact ID
          </label>
          <Button type="submit">Search</Button>
          <Show when={form.canClear}>
            <Button type="button" variant="ghost" onPress={form.clear}>
              Clear search
            </Button>
          </Show>
        </Block>
      </form>
    </section>
  );
}

function renderSystemConsole(
  system: DeepReadonly<ReturnType<typeof createSystemOverviewQuery>>,
  metrics: DeepReadonly<ReturnType<typeof createMetricsOverviewQuery>>,
  topology: DeepReadonly<ReturnType<typeof createMessagingTopologyQuery>>,
  operatorLabel: string,
) {
  const data = system.data;

  return (
    <>
      <Show when={!data && system.loading}>
        <QueryLoadingState layout="summary" description="Loading broker diagnostics..." />
      </Show>

      <Show when={!data && system.error}>
        <QueryErrorState
          title="Unable to load diagnostics"
          error={system.error}
          onRetry={() => void system.refresh()}
        />
      </Show>

      <Show when={data}>
        {(loaded) => (
          <Block direction="column" gap="sm">
            <DiagnosticsConsole
              metrics={metrics.data}
              metricsError={metrics.error}
              metricsLoading={metrics.loading}
              onRetryMetrics={() => void metrics.refresh()}
              onRetryTopology={() => void topology.refresh()}
              operatorLabel={operatorLabel}
              system={loaded}
              topology={topology.data}
              topologyError={topology.error}
              topologyLoading={topology.loading}
            />
          </Block>
        )}
      </Show>
    </>
  );
}

/** The search that the URL asks for. */
function readSearch(query: ReturnType<typeof currentRoute>["query"], selectedFamily: string) {
  return {
    query: query.get("q")?.trim() ?? "",
    routeFamily: query.get("route_family") ?? query.get("routeFamily") ?? selectedFamily,
    byId: query.get("match") === "id",
    cursor: query.get("searchCursor") ?? undefined,
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- the broker refuses a domain it does not know and the page shows that.
    domain: (query.get("searchDomain") ?? undefined) as AdminSearchDomain | undefined,
  };
}

/** A new search starts at the first page of every domain. */
function pushSearch(query: string, byId: boolean) {
  updateRouteQuery(
    {
      match: query && byId ? "id" : null,
      q: query || null,
      searchCursor: null,
      searchDomain: null,
    },
    { history: "push" },
  );
}

function renderSearchResults(
  search: Readonly<ReturnType<typeof readSearch>>,
  operator: DeepReadonly<ReturnType<typeof useOperatorScope>>,
) {
  return (
    <Show when={search.query}>
      <DiagnosticsSearchResults
        byId={search.byId}
        cursor={search.cursor}
        domain={search.domain}
        onPage={openSearchPage}
        query={search.query}
        routeFamilyId={search.routeFamily}
        routeFamilyLabel={
          operator.routeFamilies.find((family) => family.id === search.routeFamily)?.label ??
          operator.selectedRouteFamily.label
        }
      />
    </Show>
  );
}

export default function DiagnosticsPage() {
  const route = currentRoute();
  const system = createSystemOverviewQuery();
  const metrics = createMetricsOverviewQuery();
  const topology = createMessagingTopologyQuery();
  const operator = useOperatorScope();
  const search = readSearch(route.query, operator.selectedRouteFamilyId);
  const [searchDraft, setSearchDraft] = state(search.query);
  const [idDraft, setIdDraft] = state(search.byId);
  const data = system.data;
  // One note for what reads the selected family; the broker section reads all.
  const unanswered = {
    ...topology.data?.unanswered,
    ...metrics.data?.unanswered,
    ...data?.unanswered,
  };
  const refreshing = system.refreshing || metrics.refreshing || topology.refreshing;
  const stale = system.stale || metrics.stale || topology.stale;
  const partial =
    data !== null &&
    ((!isPresent(metrics.data) && isPresent(metrics.error)) ||
      (!isPresent(topology.data) && isPresent(topology.error)));

  onRouteChange((current) => {
    setSearchDraft(current.query.get("q")?.trim() ?? "");
    setIdDraft(current.query.get("match") === "id");
  });

  function refreshDiagnostics() {
    void system.refresh();
    void metrics.refresh();
    void topology.refresh();
    invalidate(BROKER_INCIDENT_KEY);
    invalidate(BROKER_LANES_KEY);
  }

  function submitSearch(event: Readonly<Event>) {
    event.preventDefault();
    pushSearch(searchDraft().trim(), idDraft());
  }

  function clearSearch() {
    setSearchDraft("");
    setIdDraft(false);
    pushSearch("", false);
  }

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          eyebrow="Infrastructure internals"
          title="Diagnostics"
          description="Advanced operational views for storage health, metrics, topology, and broker-local internals."
          primaryAction={{
            busy: refreshing,
            disabled: refreshing,
            label: "Refresh diagnostics",
            onPress: refreshDiagnostics,
          }}
          status={diagnosticsStatus({
            fetchedAt: data?.fetchedAt,
            family: operator.selectedRouteFamily.label,
            refreshing,
            partial,
            stale,
            failed: isPresent(system.error),
          })}
        />

        {renderUnansweredNote(
          data?.unanswered,
          metrics.data?.unanswered,
          topology.data?.unanswered,
        )}

        {renderSearchForm({
          draft: () => searchDraft(),
          setDraft: setSearchDraft,
          byId: () => idDraft(),
          setById: setIdDraft,
          canClear: search.query !== "",
          submit: submitSearch,
          clear: clearSearch,
        })}

        {renderSearchResults(search, operator)}

        <Show when={operator.routeFamiliesWildcard}>
          <BrokerIncident said={unanswered} />
        </Show>

        {renderSystemConsole(system, metrics, topology, operator.selectedRouteFamily.label)}
      </Block>
    </DomainPageFrame>
  );
}
