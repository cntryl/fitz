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
  Skeleton,
  VisuallyHidden,
} from "@askrjs/themes/components";
import DataTable, { type DataTableColumn } from "@/components/shared/data-table";
import TitledCell from "@/components/shared/titled-cell";
import type { DiagnosticHotspot, SuggestedQuery } from "@/adapters";
import {
  QueryCompactEmptyState,
  QueryEmptyState,
  QueryErrorState,
  QueryLoadingState,
} from "@/components/shared/query-state";
import type { MetricsOverview } from "@/features/metrics/metrics-models";
import type { SystemOverview } from "@/features/system/system-models";
import type { MessagingTopologyOverview } from "@/features/topology/topology-models";
import { scopeText } from "@/features/topology/topology-view";
import { formatDurationSeconds, formatNumber, formatTimestamp } from "@/shared/format";
import {
  adminChildHref,
  domainHref,
  domainScopeHref,
  isDomainSegment,
} from "@/shared/navigation/domains";
import { hasText, isPresent } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";

type DiagnosticsTone = "danger" | "warning" | "success" | "info";

const RESOURCE_ENDPOINT =
  /^\/api\/v1\/(\d+)\/([a-z]+)\/realms\/([^/]+)\/areas\/([^/]+)\/resources\/([^/]+?)(?:\/operations\/([^/]+?))?(?:\/events)?$/u;

type PageScope = {
  readonly area?: string | null;
  readonly operation?: string | null;
  readonly realm?: string | null;
  readonly resource?: string | null;
};

/** The admin page of a domain or one of its resources, in the family that owns it. */
function adminPageHref(domain: string, scope: PageScope, family?: string) {
  if (!isDomainSegment(domain)) {
    return null;
  }

  if (!hasText(scope.realm) || !hasText(scope.area) || !hasText(scope.resource)) {
    return domainHref(domain, family);
  }

  return domainScopeHref(
    domain,
    {
      area: scope.area,
      // An RPC route deeper than an operation has no page of its own.
      operation:
        scope.operation?.includes("/") === true ? undefined : (scope.operation ?? undefined),
      realm: scope.realm,
      resource: scope.resource,
    },
    family,
  );
}

/** The broker suggests API addresses; open the admin page that shows the same data. */
function endpointPageHref(endpoint: string) {
  if (endpoint === "/api/v1/all/metrics") {
    return adminChildHref("metrics");
  }

  const match = RESOURCE_ENDPOINT.exec(endpoint);
  if (!match) {
    return null;
  }

  const [, family, domain = "", realm = "", area = "", resource = "", operation] = match;

  return adminPageHref(
    domain,
    {
      area: decodeURIComponent(area),
      operation: operation === undefined ? undefined : decodeURIComponent(operation),
      realm: decodeURIComponent(realm),
      resource: decodeURIComponent(resource),
    },
    family,
  );
}

interface DiagnosticsConsoleProps {
  readonly metrics?: MetricsOverview | null;
  readonly metricsError?: unknown;
  readonly metricsLoading?: boolean;
  readonly onRetryMetrics?: () => void;
  readonly onRetryTopology?: () => void;
  readonly operatorLabel: string;
  readonly system: SystemOverview;
  readonly topology?: MessagingTopologyOverview | null;
  readonly topologyError?: unknown;
  readonly topologyLoading?: boolean;
}

interface InfrastructureRow {
  readonly action: string;
  readonly detail: string;
  readonly href: string;
  readonly signal: string;
  readonly value: string | number | null;
}

interface DomainInternalRow {
  readonly activity: number;
  readonly cumulativeFailures: number | null;
  /** Some of the counters were not measured, so the sum leaves them out. */
  readonly cumulativeIncomplete?: boolean;
  readonly domain: string;
  readonly href: string;
  readonly internals: string;
}

interface CapabilityRow {
  readonly capability: string;
  readonly owner: string;
  readonly status: "Existing API" | "Not exposed";
  readonly why: string;
}

interface MetricFamilyRow {
  readonly help: string;
  readonly name: string;
  readonly samples: number;
  readonly type: string;
}

function severityTone(severity: string | undefined): DiagnosticsTone {
  if (severity === "critical" || severity === "high") return "danger";
  if (severity === "medium" || severity === "low") return "warning";
  if (severity === "informational") return "success";

  return "info";
}

function badgeVariantForTone(tone: DiagnosticsTone) {
  if (tone === "danger") return "danger";
  if (tone === "warning") return "warning";
  if (tone === "success") return "success";

  return "info";
}

function fixedRate(value: number) {
  return `${value.toFixed(2)} / sec`;
}

function buildInfrastructureRows(
  system: DeepReadonly<SystemOverview>,
  topologyLoading: boolean,
  topology?: DeepReadonly<MessagingTopologyOverview | null>,
  metrics?: MetricsOverview | null,
): InfrastructureRow[] {
  const missingTopology = topologyLoading ? null : "Unavailable";
  return [
    {
      action: "Review sessions",
      detail: "Open broker connections in the current admin snapshot.",
      href: adminChildHref("sessions"),
      signal: "Connections",
      value: system.broker.connections,
    },
    {
      action: "Review sessions",
      detail: "Authenticated sessions currently visible to admin.",
      href: adminChildHref("sessions"),
      signal: "Sessions",
      value: system.broker.sessions,
    },
    {
      action: "Review topology",
      detail: "Broker-local message throughput from global stats.",
      href: `${adminChildHref("diagnostics")}#diagnostic-hotspots`,
      signal: "Messages / sec",
      value:
        system.unavailableFields?.includes("/broker/messages_per_second") === true
          ? "Not measured"
          : fixedRate(system.broker.messagesPerSecond),
    },
    {
      action: "Review Route Families",
      detail: "Route-family groups from the topology snapshot.",
      href: "/",
      signal: "Route families",
      value: topology?.sessionGroups.length ?? missingTopology,
    },
    {
      action: "Review topology",
      detail: "Visible topology connections; truncated means more data exists server-side.",
      href: `${adminChildHref("diagnostics")}#diagnostic-hotspots`,
      signal: "Topology connections",
      value: topology
        ? `${formatNumber(topology.connections.total)}${topology.connections.truncated ? " truncated" : ""}`
        : missingTopology,
    },
    {
      action: "Open metrics",
      detail: "Structured metric families from the live route-family metrics snapshot.",
      href: adminChildHref("metrics"),
      signal: "Metric families",
      value: metrics?.families.length ?? system.metrics.lineCount,
    },
    {
      action: "Review router pressure",
      detail: "Cumulative backpressure total exposed by topology diagnostics.",
      href: `${adminChildHref("diagnostics")}#diagnostic-hotspots`,
      signal: "Router backpressure total",
      value:
        topology?.unavailableFields?.includes("/broker/router_backpressure_total") === true
          ? "Not measured"
          : (topology?.broker.routerBackpressureTotal ?? missingTopology),
    },
  ];
}

/**
 * Add up the counters that were measured. A counter that was not measured is
 * left out, and the sum says so; there is no sum if none was measured.
 */
export function sumMeasured(
  system: DeepReadonly<SystemOverview>,
  domain: string,
  counters: Readonly<Record<string, number>>,
) {
  const measured = Object.entries(counters).filter(
    ([field]) => system.unavailableFields?.includes(`/domains/${domain}/${field}`) !== true,
  );

  return {
    cumulativeFailures:
      measured.length > 0 ? measured.reduce((sum, [, value]) => sum + value, 0) : null,
    cumulativeIncomplete: measured.length > 0 && measured.length < Object.keys(counters).length,
  };
}

function buildDomainRows(system: DeepReadonly<SystemOverview>): DomainInternalRow[] {
  const domains = system.domains;

  return [
    {
      activity:
        domains.queue.messagesPending +
        domains.queue.messagesReady +
        domains.queue.messagesDelayed +
        domains.queue.inflightActive,
      cumulativeFailures: null,
      domain: "Queue",
      href: domainHref("queue"),
      internals: `${formatNumber(domains.queue.messagesReady)} ready / ${formatNumber(
        domains.queue.inflightActive,
      )} inflight / ${formatNumber(domains.queue.messagesDeadLettered)} dead-lettered`,
    },
    {
      activity: domains.rpc.requestsPending + domains.rpc.pendingRoutesActive,
      ...sumMeasured(system, "rpc", {
        failure_total: domains.rpc.failureTotal,
        request_timeouts_total: domains.rpc.requestTimeoutsTotal,
        responses_dropped_closed_caller_total: domains.rpc.responsesDroppedClosedCallerTotal,
        responses_missing_pending_total: domains.rpc.responsesMissingPendingTotal,
        invalid_sequence_errors_dropped_total: domains.rpc.invalidSequenceErrorsDroppedTotal,
        invalid_sequence_errors_forwarded_total: domains.rpc.invalidSequenceErrorsForwardedTotal,
        invalid_sequence_responses_total: domains.rpc.invalidSequenceResponsesTotal,
      }),
      domain: "RPC",
      href: domainHref("rpc"),
      internals: `${formatNumber(domains.rpc.workersRegistered)} workers / ${formatNumber(
        domains.rpc.requestsPending,
      )} pending`,
    },
    {
      activity: domains.notice.subscriptionsActive,
      ...sumMeasured(system, "notice", {
        delivery_drops_total: domains.notice.deliveryDropsTotal,
        failure_total: domains.notice.failureTotal,
        wildcard_limit_rejects_total: domains.notice.wildcardLimitRejectsTotal,
      }),
      domain: "Notice",
      href: domainHref("notice"),
      internals: `${formatNumber(domains.notice.subscriptionsActive)} subscriptions`,
    },
    {
      activity: domains.schedule.pendingFireClaims + domains.schedule.subscriptionsActive,
      ...sumMeasured(system, "schedule", {
        ack_failures_total: domains.schedule.ackFailuresTotal,
        cancel_persistence_failures_total: domains.schedule.cancelPersistenceFailuresTotal,
        create_persistence_failures_total: domains.schedule.createPersistenceFailuresTotal,
        notify_failures_total: domains.schedule.notifyFailuresTotal,
        overdue_normalizations_total: domains.schedule.overdueNormalizationsTotal,
        upsert_persistence_failures_total: domains.schedule.upsertPersistenceFailuresTotal,
      }),
      domain: "Schedule",
      href: domainHref("schedule"),
      internals: `${formatNumber(domains.schedule.schedulesActive)} schedules / ${domains.schedule.executionsPerMinute.toFixed(
        2,
      )} exec/min`,
    },
    {
      activity: domains.stream.subscriptionsActive,
      ...sumMeasured(system, "stream", {
        append_conflicts_total: domains.stream.appendConflictsTotal,
        failure_total: domains.stream.failureTotal,
        notify_drops_total: domains.stream.notifyDropsTotal,
      }),
      domain: "Stream",
      href: domainHref("stream"),
      internals: `${formatNumber(domains.stream.streamsActive)} streams / ${formatNumber(
        domains.stream.eventsTotal,
      )} events`,
    },
    {
      activity: domains.lease.waiterDepth,
      ...sumMeasured(system, "lease", {
        acquire_timeouts_total: domains.lease.acquireTimeoutsTotal,
        failure_total: domains.lease.failureTotal,
        forced_releases_total: domains.lease.forcedReleasesTotal,
        invalid_token_rejects_total: domains.lease.invalidTokenRejectsTotal,
      }),
      domain: "Lease",
      href: domainHref("lease"),
      internals: `${formatNumber(domains.lease.leasesActive)} active / oldest ${formatDurationSeconds(
        domains.lease.oldestLeaseAgeSeconds,
      )}`,
    },
    {
      activity: domains.kv.transactionsActive,
      ...sumMeasured(system, "kv", {
        commits_failed_total: domains.kv.commitsFailedTotal,
        invalid_transaction_rejects_total: domains.kv.invalidTransactionRejectsTotal,
      }),
      domain: "KV",
      href: domainHref("kv"),
      internals: `${formatNumber(domains.kv.transactionsActive)} tx`,
    },
  ];
}

const capabilityRows: CapabilityRow[] = [
  {
    capability: "Structured metrics",
    owner: "Broker",
    status: "Existing API",
    why: "Used for counter-level inspection, failure counters, and advanced metric sampling.",
  },
  {
    capability: "Messaging topology",
    owner: "Broker",
    status: "Existing API",
    why: "Used for hotspots, connection state, route-family groups, and current flow pressure.",
  },
  {
    capability: "Active sessions",
    owner: "Admin API",
    status: "Existing API",
    why: "Used for transport/session diagnostics without assigning durable ownership meaning.",
  },
  {
    capability: "Storage health",
    owner: "Storage layer",
    status: "Not exposed",
    why: "No current admin endpoint exposes storage device health or persistence lag as a scoped diagnostic view.",
  },
  {
    capability: "Replication",
    owner: "Storage layer",
    status: "Not exposed",
    why: "No current admin endpoint exposes replication topology, lag, or quorum state.",
  },
  {
    capability: "Checkpointing",
    owner: "Storage layer",
    status: "Not exposed",
    why: "No current admin endpoint exposes checkpoint age, checkpoint failures, or recovery window.",
  },
  {
    capability: "Compaction",
    owner: "Storage layer",
    status: "Not exposed",
    why: "No current admin endpoint exposes compaction backlog, segment pressure, or compaction failures.",
  },
];

function metricFamilyRows(metrics?: MetricsOverview | null): MetricFamilyRow[] {
  return (
    metrics?.families.map((family) => ({
      help: family.help ?? "No help text",
      name: family.name,
      samples: family.samples.length,
      type: family.type ?? "unknown",
    })) ?? []
  );
}

function suggestedQueriesFrom(
  system: DeepReadonly<SystemOverview>,
  topology?: DeepReadonly<MessagingTopologyOverview | null>,
) {
  const fromTopology = topology?.diagnostics.incident_summary.suggested_next_queries;

  return fromTopology && fromTopology.length > 0
    ? fromTopology
    : system.diagnostics.incident_summary.suggested_next_queries;
}

function hotspotsFrom(
  system: DeepReadonly<SystemOverview>,
  topology?: DeepReadonly<MessagingTopologyOverview | null>,
) {
  const fromTopology = topology?.diagnostics.hotspots;

  return fromTopology && fromTopology.length > 0 ? fromTopology : system.diagnostics.hotspots;
}

function suggestedQueryKey(query: DeepReadonly<SuggestedQuery>) {
  return `${query.priority}:${query.endpoint}:${query.title}`;
}

function hotspotKey(hotspot: DeepReadonly<DiagnosticHotspot>) {
  return JSON.stringify([
    hotspot.domain,
    hotspot.family,
    hotspot.realm,
    hotspot.area,
    hotspot.resource,
    hotspot.operation,
    hotspot.current_stage,
  ]);
}

const infrastructureColumns: readonly DataTableColumn<InfrastructureRow>[] = [
  {
    id: "signal",
    header: "Signal",
    width: "52%",
    cellComponent: ({ row }) => <TitledCell subtitle={row.detail}>{row.signal}</TitledCell>,
  },
  {
    id: "value",
    header: "Value",
    width: "20%",
    cellComponent: ({ row }) =>
      row.value === null ? (
        <>
          <VisuallyHidden>Loading</VisuallyHidden>
          <Skeleton width="4rem" />
        </>
      ) : (
        <span class="diagnostics-value-cell">{row.value}</span>
      ),
  },
  {
    id: "action",
    header: "Action",
    width: "28%",
    cellComponent: ({ row }) => (
      <Link class="text-link" href={row.href}>
        {row.action}
      </Link>
    ),
  },
];
const domainColumns: readonly DataTableColumn<DomainInternalRow>[] = [
  {
    id: "domain",
    header: "Domain",
    width: "48%",
    cellComponent: ({ row }) => (
      <TitledCell subtitle={row.internals}>
        <Link class="text-link" href={row.href}>
          {row.domain}
        </Link>
      </TitledCell>
    ),
  },
  {
    id: "activity",
    header: "Current activity",
    width: "24%",
    cellComponent: ({ row }) => <span>{formatNumber(row.activity)}</span>,
  },
  {
    id: "cumulative-failures",
    header: "Cumulative signals",
    width: "28%",
    cellComponent: ({ row }) => (
      <Badge variant="outline">
        {row.cumulativeFailures === null ? "--" : formatNumber(row.cumulativeFailures)}
        {row.cumulativeIncomplete === true ? " (incomplete)" : null}
      </Badge>
    ),
  },
];
const hotspotColumns: readonly DataTableColumn<DeepReadonly<DiagnosticHotspot>>[] = [
  {
    id: "scope",
    header: "Route",
    width: "56%",
    cellComponent: ({ row }) => {
      const href = adminPageHref(row.domain, row, row.family?.toString());
      const label = scopeText(row) || "Broker";

      return (
        <TitledCell
          subtitle={row.explanation_hints[0] ?? row.likely_bottleneck ?? "Review diagnostics"}
        >
          {hasText(href) ? (
            <Link class="text-link" href={href}>
              {label}
            </Link>
          ) : (
            label
          )}
        </TitledCell>
      );
    },
  },
  {
    id: "severity",
    header: "Severity",
    width: "18%",
    cellComponent: ({ row }) => (
      <Badge variant={badgeVariantForTone(severityTone(row.severity))}>{row.severity}</Badge>
    ),
  },
  {
    id: "stage",
    header: "Stage",
    width: "26%",
    cellComponent: ({ row }) => (
      <span class="domain-table-cell-truncate" title={row.current_stage}>
        {row.current_stage}
      </span>
    ),
  },
];
const suggestedColumns: readonly DataTableColumn<SuggestedQuery>[] = [
  {
    id: "priority",
    header: "Priority",
    width: "14%",
    cellComponent: ({ row }) => <span>{row.priority}</span>,
  },
  {
    id: "title",
    header: "Query",
    width: "50%",
    cellComponent: ({ row }) => (
      <TitledCell subtitle={row.remediation || row.rationale}>{row.title}</TitledCell>
    ),
  },
  {
    id: "endpoint",
    header: "Endpoint",
    width: "36%",
    cellComponent: ({ row }) => {
      const href = endpointPageHref(row.endpoint);
      const label = <code title={row.endpoint}>{row.endpoint}</code>;

      return hasText(href) ? (
        <Link class="text-link diagnostics-code-cell" href={href}>
          {label}
        </Link>
      ) : (
        <a
          class="text-link diagnostics-code-cell"
          href={row.endpoint}
          target="_blank"
          rel="noreferrer"
        >
          {label}
        </a>
      );
    },
  },
];
const metricColumns: readonly DataTableColumn<MetricFamilyRow>[] = [
  {
    id: "name",
    header: "Family",
    width: "64%",
    cellComponent: ({ row }) => (
      <TitledCell subtitle={row.help}>
        <Link
          class="text-link"
          href={`${adminChildHref("metrics")}?q=${encodeURIComponent(row.name)}`}
        >
          {row.name}
        </Link>
      </TitledCell>
    ),
  },
  {
    id: "type",
    header: "Type",
    width: "18%",
    cellComponent: ({ row }) => <span>{row.type}</span>,
  },
  {
    id: "samples",
    header: "Samples",
    width: "18%",
    cellComponent: ({ row }) => <span>{formatNumber(row.samples)}</span>,
  },
];

function renderIncidentSummary(
  operatorLabel: string,
  incident: DeepReadonly<SystemOverview["diagnostics"]["incident_summary"]>,
  nextQuery: string | null | undefined,
  generatedAt: string,
) {
  return (
    <Card padding="sm" variant="default">
      <CardHeader>
        <Block direction="row" justify="between" align="start" gap="sm" wrap={true}>
          <Block direction="column" gap="xs">
            <CardTitle titleAs="h2">Diagnostics console</CardTitle>
            <CardDescription>
              Infrastructure internals for {operatorLabel}: topology pressure, suggested follow-up
              queries, metrics families, and exposed diagnostics.
            </CardDescription>
          </Block>
          <Badge variant={badgeVariantForTone(severityTone(incident.severity))}>
            {incident.severity}
          </Badge>
        </Block>
      </CardHeader>
      <CardContent>
        <div class="diagnostics-summary-grid">
          <div class="diagnostics-summary-card">
            <span class="domain-header-kicker">Incident</span>
            <strong>{incident.title}</strong>
            <span>{incident.explanation}</span>
          </div>
          <div class="diagnostics-summary-card">
            <span class="domain-header-kicker">Status</span>
            <strong>{incident.status}</strong>
            <span>Confidence {(incident.confidence * 100).toFixed(0)}%</span>
          </div>
          <div class="diagnostics-summary-card">
            <span class="domain-header-kicker">Next query</span>
            <strong>{nextQuery ?? "No follow-up needed"}</strong>
            <span>Generated {formatTimestamp(generatedAt)}</span>
          </div>
        </div>
      </CardContent>
    </Card>
  );
}

function renderHotspots(
  hotspots: readonly DeepReadonly<DiagnosticHotspot>[],
  loading: boolean,
  error: unknown,
  onRetry: (() => void) | undefined,
) {
  return (
    <Card id="diagnostic-hotspots" padding="sm" variant="default">
      <CardHeader>
        <CardTitle titleAs="h2">Hotspots</CardTitle>
        <CardDescription>
          Broker-generated diagnostic hotspots from the current topology or global stats snapshot.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <Show when={loading}>
          <QueryLoadingState description="Loading topology hotspots..." />
        </Show>
        <Show when={error}>
          <QueryErrorState
            title="Unable to load topology diagnostics"
            error={error}
            onRetry={onRetry}
          />
        </Show>
        <Show when={!loading && !isPresent(error)}>
          <Show
            when={hotspots.length === 0}
            fallback={
              <DataTable<DeepReadonly<DiagnosticHotspot>>
                ariaLabel="Diagnostic hotspots"
                class="diagnostics-data-table"
                columns={hotspotColumns}
                getKey={hotspotKey}
                rows={hotspots}
              />
            }
          >
            <QueryEmptyState
              title="No diagnostic hotspots"
              description="The broker did not report pressure hotspots in this snapshot."
            />
          </Show>
        </Show>
      </CardContent>
    </Card>
  );
}

function renderSuggestedQueries(suggestedQueries: DeepReadonly<SuggestedQuery[]>) {
  return (
    <Card padding="sm" variant="default">
      <CardHeader>
        <CardTitle titleAs="h2">Suggested queries</CardTitle>
        <CardDescription>
          Backend-provided follow-up queries and remediation hints. These are diagnostics pointers,
          not domain workflow replacements.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <Show
          when={suggestedQueries.length === 0}
          fallback={
            <DataTable<SuggestedQuery>
              ariaLabel="Suggested diagnostic queries"
              class="diagnostics-data-table"
              columns={suggestedColumns}
              getKey={suggestedQueryKey}
              rows={suggestedQueries}
            />
          }
        >
          <QueryCompactEmptyState
            title="No suggested queries"
            description="The broker did not recommend a follow-up query for this snapshot."
          />
        </Show>
      </CardContent>
    </Card>
  );
}

function renderMetricFamilies(
  familyRows: DeepReadonly<ReturnType<typeof metricFamilyRows>>,
  loading: boolean,
  error: unknown,
  onRetry: (() => void) | undefined,
) {
  return (
    <Card padding="sm" variant="default">
      <CardHeader>
        <Block direction="row" justify="between" align="start" gap="sm" wrap={true}>
          <Block direction="column" gap="xs">
            <CardTitle titleAs="h2">Metric families</CardTitle>
            <CardDescription>
              Structured metric families for storage-adjacent, routing, pressure, and failure
              diagnostics.
            </CardDescription>
          </Block>
          <Button asChild size="sm" variant="outline">
            <Link href={adminChildHref("metrics")}>Open metrics explorer</Link>
          </Button>
        </Block>
      </CardHeader>
      <CardContent>
        <Show when={loading}>
          <QueryLoadingState description="Loading metric families..." />
        </Show>
        <Show when={error}>
          <QueryErrorState title="Unable to load metric families" error={error} onRetry={onRetry} />
        </Show>
        <Show when={!loading && !isPresent(error)}>
          <Show
            when={familyRows.length === 0}
            fallback={
              <DataTable<MetricFamilyRow>
                ariaLabel="Diagnostic metric families"
                class="diagnostics-data-table"
                columns={metricColumns}
                getKey={(row) => row.name}
                rows={familyRows}
              />
            }
          >
            <QueryEmptyState
              title="No metric families"
              description="The metrics endpoint did not return parseable metric families."
            />
          </Show>
        </Show>
      </CardContent>
    </Card>
  );
}

function renderCapabilities() {
  return (
    <section class="domain-section">
      <div class="domain-section-header">
        <div>
          <h2>Advanced operational views</h2>
          <p>What Diagnostics can inspect today and what is not exposed by the admin API.</p>
        </div>
      </div>

      <div class="diagnostics-contract-grid">
        <For each={capabilityRows} by={(row) => row.capability}>
          {(row) => (
            <div class="diagnostics-contract-card">
              <Block direction="row" justify="between" align="start" gap="xs">
                <strong>{row.capability}</strong>
                <Badge variant={row.status === "Existing API" ? "success" : "outline"}>
                  {row.status}
                </Badge>
              </Block>
              <p class="domain-muted">{row.owner}</p>
              <p>{row.why}</p>
            </div>
          )}
        </For>
      </div>
    </section>
  );
}

export default function DiagnosticsConsole({
  metrics,
  metricsError,
  metricsLoading = false,
  onRetryMetrics,
  onRetryTopology,
  operatorLabel,
  system,
  topology,
  topologyError,
  topologyLoading = false,
}: DeepReadonly<DiagnosticsConsoleProps>) {
  const incident = topology?.diagnostics.incident_summary ?? system.diagnostics.incident_summary;
  const recommendedNextQuery =
    incident.status === "healthy" || incident.severity === "informational"
      ? null
      : incident.recommended_next_query;
  const infrastructureRows = buildInfrastructureRows(system, topologyLoading, topology, metrics);
  const domainRows = buildDomainRows(system);
  const hotspots = hotspotsFrom(system, topology);
  const suggestedQueries = suggestedQueriesFrom(system, topology);
  const familyRows = metricFamilyRows(metrics);

  return (
    <Block direction="column" gap="sm">
      {renderIncidentSummary(
        operatorLabel,
        incident,
        recommendedNextQuery,
        topology?.generatedAt ?? system.fetchedAt,
      )}

      <Card padding="sm" variant="default">
        <CardHeader>
          <CardTitle titleAs="h2">Infrastructure signals</CardTitle>
          <CardDescription>
            Broker internals, topology shape, route-family groups, router pressure, and metrics
            coverage.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <DataTable<InfrastructureRow>
            ariaLabel="Infrastructure diagnostic signals"
            class="diagnostics-data-table"
            columns={infrastructureColumns}
            getKey={(row) => row.signal}
            rows={infrastructureRows}
          />
        </CardContent>
      </Card>

      <Card padding="sm" variant="default">
        <CardHeader>
          <CardTitle titleAs="h2">Domain internals</CardTitle>
          <CardDescription>
            Current activity and cumulative process counters stay separate so historical totals do
            not masquerade as active incidents.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <DataTable<DomainInternalRow>
            ariaLabel="Domain internal diagnostic counters"
            class="diagnostics-data-table"
            columns={domainColumns}
            getKey={(row) => row.domain}
            rows={domainRows}
          />
        </CardContent>
      </Card>

      {renderCapabilities()}

      {renderHotspots(hotspots, topologyLoading, topologyError, onRetryTopology)}

      {renderSuggestedQueries(suggestedQueries)}

      {renderMetricFamilies(familyRows, metricsLoading, metricsError, onRetryMetrics)}
    </Block>
  );
}
