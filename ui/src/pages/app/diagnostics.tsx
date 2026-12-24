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

export default function DiagnosticsPage() {
  const route = currentRoute();
  const system = createSystemOverviewQuery();
  const metrics = createMetricsOverviewQuery();
  const topology = createMessagingTopologyQuery();
  const operator = useOperatorScope();
  const searchQuery = route.query.get("q")?.trim() ?? "";
  const searchRouteFamily =
    route.query.get("route_family") ??
    route.query.get("routeFamily") ??
    operator.selectedRouteFamilyId;
  const searchById = route.query.get("match") === "id";
  const searchCursor = route.query.get("searchCursor") ?? undefined;
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- the broker refuses a domain it does not know and the page shows that.
  const searchDomain = (route.query.get("searchDomain") ?? undefined) as
    | AdminSearchDomain
    | undefined;
  const [searchDraft, setSearchDraft] = state(searchQuery);
  const [idDraft, setIdDraft] = state(searchById);
  const data = system.data;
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
    const query = searchDraft().trim();

    updateRouteQuery(
      {
        match: query && idDraft() ? "id" : null,
        q: query || null,
        searchCursor: null,
        searchDomain: null,
      },
      { history: "push" },
    );
  }

  function clearSearch() {
    setSearchDraft("");
    setIdDraft(false);
    updateRouteQuery(
      { match: null, q: null, searchCursor: null, searchDomain: null },
      { history: "push" },
    );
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
          status={{
            detail: data
              ? `Snapshot ${formatRelativeTime(data.fetchedAt)} for ${operator.selectedRouteFamily.label}.`
              : `Loading diagnostics for ${operator.selectedRouteFamily.label}.`,
            label: refreshing
              ? "Refreshing"
              : partial
                ? "Partial"
                : data
                  ? stale
                    ? "Stale"
                    : "Live"
                  : isPresent(system.error)
                    ? "Unavailable"
                    : "Loading",
            tone: refreshing
              ? "info"
              : partial || (data !== null && stale)
                ? "warning"
                : data
                  ? "success"
                  : isPresent(system.error)
                    ? "danger"
                    : "info",
          }}
        />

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
          <form role="search" onSubmit={submitSearch}>
            <Block direction="row" align="end" gap="xs" wrap={true}>
              <div class="auth-field">
                <Label for="diagnostics-query">Search</Label>
                <Input
                  id="diagnostics-query"
                  aria-label="Search diagnostics"
                  name="diagnostics-query"
                  type="search"
                  value={() => searchDraft()}
                  onInput={(event: Readonly<Event>) => {
                    setSearchDraft(inputValue(event));
                  }}
                />
              </div>
              <label class="domain-muted">
                <input
                  type="checkbox"
                  checked={() => idDraft()}
                  onChange={(event: Readonly<Event>) => {
                    setIdDraft(inputChecked(event));
                  }}
                />{" "}
                Exact ID
              </label>
              <Button type="submit">Search</Button>
              <Show when={searchQuery}>
                <Button type="button" variant="ghost" onPress={clearSearch}>
                  Clear search
                </Button>
              </Show>
            </Block>
          </form>
        </section>

        <Show when={searchQuery}>
          <DiagnosticsSearchResults
            byId={searchById}
            cursor={searchCursor}
            domain={searchDomain}
            onPage={openSearchPage}
            query={searchQuery}
            routeFamilyId={searchRouteFamily}
            routeFamilyLabel={
              operator.routeFamilies.find((family) => family.id === searchRouteFamily)?.label ??
              operator.selectedRouteFamily.label
            }
          />
        </Show>

        <Show when={operator.routeFamiliesWildcard}>
          <BrokerIncident />
        </Show>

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
                operatorLabel={operator.selectedRouteFamily.label}
                system={loaded}
                topology={topology.data}
                topologyError={topology.error}
                topologyLoading={topology.loading}
              />
            </Block>
          )}
        </Show>
      </Block>
    </DomainPageFrame>
  );
}
