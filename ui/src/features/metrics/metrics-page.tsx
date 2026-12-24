import { state } from "@askrjs/askr";
import { For, Show } from "@askrjs/askr/control";
import { currentRoute, updateRouteQuery } from "@askrjs/askr/router";
import { Input } from "@askrjs/ui";
import { Button, Text, Block } from "@askrjs/themes/components";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@askrjs/themes/components";
import DomainHeader from "@/components/shared/domain-header";
import CountChart from "@/components/shared/count-chart";
import DataTable, { type DataTableColumn } from "@/components/shared/data-table";
import TitledCell from "@/components/shared/titled-cell";
import DomainMetricTable from "@/components/shared/domain-metric-table";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import {
  QueryCompactEmptyState,
  QueryEmptyState,
  QueryErrorState,
  QueryLoadingState,
} from "@/components/shared/query-state";
import type { MetricFamily } from "@/features/metrics/metrics-models";
import { createMetricsOverviewQuery } from "@/features/metrics/metrics-query";
import { formatNumber } from "@/shared/format";
import { inputValue } from "@/shared/form-events";
import type { DeepReadonly } from "@/shared/types";
import { renderUnansweredNote } from "@/components/shared/unanswered-note";

type MetricsHeaderTone = "default" | "info" | "success" | "warning" | "danger";

type MetricsSampleRow = {
  readonly family: string;
  readonly labels: string;
  readonly type: string;
  readonly value: number;
};

interface MetricsPostureSummary {
  readonly label: string;
  readonly tone: MetricsHeaderTone;
}

interface MetricsShortcut {
  readonly label: string;
  readonly query: string;
  readonly test: (name: string) => boolean;
}

const metricsShortcuts: MetricsShortcut[] = [
  { label: "Queue", query: "queue", test: (name: string) => name.includes("queue") },
  { label: "RPC", query: "rpc", test: (name: string) => name.includes("rpc") },
  { label: "Stream", query: "stream", test: (name: string) => name.includes("stream") },
  { label: "Lease", query: "lease", test: (name: string) => name.includes("lease") },
  { label: "Notice", query: "notice", test: (name: string) => name.includes("notice") },
  { label: "KV", query: "kv", test: (name: string) => name.includes("kv") },
  {
    label: "Failures",
    query: "fail",
    test(name: string) {
      return /(fail|reject|drop|timeout|rollback|invalid|wrong|missing|error)/u.test(name);
    },
  },
  {
    label: "Counters",
    query: "_total",
    test(name: string) {
      return name.endsWith("_total") || name.includes("total");
    },
  },
];

const emptySummaryCards = {
  broker: [],
  delivery: [],
  coordination: [],
  state: [],
  failures: [],
};

function buildFamilyIndex(families: readonly MetricFamily[]) {
  return new Map(families.map((family) => [family.name, family]));
}

function observedFamilyValue(index: ReadonlyMap<string, MetricFamily>, name: string) {
  const family = index.get(name);

  return family !== undefined && family.samples.length > 0
    ? family.samples.reduce((sum, sample) => sum + sample.value, 0)
    : null;
}

function queueMessageCounts(index: ReadonlyMap<string, MetricFamily>) {
  return [
    { label: "Pending", name: "fitz_queue_messages_pending" },
    { label: "In flight", name: "fitz_queue_inflight_active" },
    { label: "Dead-lettered", name: "fitz_queue_messages_dead_lettered", tone: "danger" as const },
  ].flatMap(({ label, name, tone }) => {
    const count = observedFamilyValue(index, name);
    return count === null ? [] : [{ label, count, tone }];
  });
}

function familyValue(index: ReadonlyMap<string, MetricFamily>, name: string) {
  return observedFamilyValue(index, name) ?? "--";
}

function fixedFamilyValue(index: ReadonlyMap<string, MetricFamily>, name: string) {
  const value = observedFamilyValue(index, name);

  return value === null ? "--" : value.toFixed(2);
}

function summarizeSnapshot(index: ReadonlyMap<string, MetricFamily>): MetricsPostureSummary {
  const deadLetters = observedFamilyValue(index, "fitz_queue_messages_dead_lettered");
  const activitySignals = [
    { label: "queue pending", name: "fitz_queue_messages_pending" },
    { label: "queue inflight", name: "fitz_queue_inflight_active" },
    { label: "RPC pending", name: "fitz_rpc_requests_pending" },
    { label: "lease waiters", name: "fitz_lease_waiter_depth" },
    { label: "schedule claims", name: "fitz_schedule_pending_fire_claims" },
    { label: "schedule ack retries", name: "fitz_schedule_pending_ack_retries" },
    { label: "stream append sessions", name: "fitz_stream_append_sessions_active" },
    { label: "KV transactions", name: "fitz_kv_transactions_active" },
    { label: "notice subscriptions", name: "fitz_notice_subscriptions_active" },
  ].map((signal) => Object.assign(signal, { value: observedFamilyValue(index, signal.name) }));

  if (deadLetters !== null && deadLetters > 0) {
    return {
      label: "Attention",
      tone: "danger" as const,
    };
  }

  const missingSignals = activitySignals.filter((signal) => signal.value === null);
  if (missingSignals.length > 0 || deadLetters === null) {
    return {
      label: "Incomplete",
      tone: "warning" as const,
    };
  }

  const activeSignals = activitySignals.flatMap((signal) =>
    signal.value !== null && signal.value > 0 ? [{ label: signal.label, value: signal.value }] : [],
  );
  if (activeSignals.length > 0) {
    return {
      label: "Active",
      tone: "info" as const,
    };
  }

  return {
    label: "Quiet",
    tone: "success",
  };
}

/** Label, metric family and caption of every summary row. */
type CardRead = (index: Parameters<typeof familyValue>[0], name: string) => number | string;
type CardRow = readonly [label: string, metric: string, caption: string, read?: CardRead];

const SUMMARY_ROWS: Readonly<
  Record<"broker" | "delivery" | "coordination" | "state" | "failures", readonly CardRow[]>
> = {
  broker: [
    ["Uptime", "fitz_uptime_seconds", "seconds"],
    ["Connections", "fitz_connections_total", "open"],
    ["Sessions", "fitz_sessions_total", "active"],
    ["Messages received", "fitz_messages_received_total", "lifetime total"],
    ["Messages sent", "fitz_messages_sent_total", "lifetime total"],
    ["Router backpressure", "fitz_router_backpressure_total", "drops"],
    ["High-lane backpressure", "fitz_router_high_lane_backpressure_total", "drops"],
  ],
  delivery: [
    ["Queue ready", "fitz_queue_ready_gauge", "messages"],
    ["Queue delayed", "fitz_queue_delayed_gauge", "messages"],
    ["Queue oldest message age", "fitz_queue_oldest_message_age_seconds", "seconds"],
    ["Queue backlog age", "fitz_queue_oldest_backlog_age_seconds", "seconds"],
    ["RPC workers", "fitz_rpc_workers_registered", "registered"],
    ["RPC pending", "fitz_rpc_requests_pending", "requests"],
    ["RPC oldest pending age", "fitz_rpc_oldest_pending_request_age_seconds", "seconds"],
  ],
  coordination: [
    ["Lease active", "fitz_lease_active", "claims"],
    ["Lease waiters", "fitz_lease_waiter_depth", "waiters"],
    ["Lease oldest age", "fitz_lease_oldest_lease_age_seconds", "seconds"],
    ["Schedule active", "fitz_schedule_active", "jobs"],
    ["Schedule pending claims", "fitz_schedule_pending_fire_claims", "claims"],
    ["Schedule ack retries", "fitz_schedule_pending_ack_retries", "retries"],
    ["Stream append sessions", "fitz_stream_append_sessions_active", "sessions"],
    ["Stream subscriptions", "fitz_stream_subscriptions_active", "subscriptions"],
  ],
  state: [
    ["KV transactions", "fitz_kv_transactions_active", "active"],
    ["Notice subscriptions", "fitz_notice_subscriptions_active", "subscriptions"],
    ["Notice routes", "fitz_notice_routes_active", "routes"],
    ["Notice peak subscribers", "fitz_notice_max_route_subscribers", "peak"],
    ["Stream active", "fitz_stream_active", "streams"],
    ["Stream events", "fitz_stream_events_total", "committed"],
    [
      "Schedule executions / min",
      "fitz_schedule_executions_per_minute",
      "per minute",
      fixedFamilyValue,
    ],
  ],
  failures: [
    ["Queue redeliveries", "fitz_queue_redeliveries_total", "events"],
    ["Queue notify drops", "fitz_queue_notify_drops_total", "drops"],
    ["RPC backpressure rejects", "fitz_rpc_backpressure_rejects_total", "drops"],
    ["RPC request timeouts", "fitz_rpc_request_timeouts_total", "timeouts"],
    ["RPC missing pending", "fitz_rpc_responses_missing_pending_total", "responses"],
    ["Lease acquire timeouts", "fitz_lease_acquire_timeouts_total", "timeouts"],
    ["Lease forced releases", "fitz_lease_forced_releases_total", "releases"],
    ["Lease invalid tokens", "fitz_lease_invalid_token_rejects_total", "rejects"],
    ["Notice delivery drops", "fitz_notice_delivery_drops_total", "drops"],
    ["Notice wildcard rejects", "fitz_notice_wildcard_limit_rejects_total", "rejects"],
    ["Schedule notify failures", "fitz_schedule_notify_failures_total", "failures"],
    ["Schedule ack failures", "fitz_schedule_ack_failures_total", "failures"],
    ["Stream notify drops", "fitz_stream_notify_drops_total", "drops"],
    ["KV commit failures", "fitz_kv_commits_failed_total", "failures"],
  ],
};

function familyCardMetrics(index: ReadonlyMap<string, MetricFamily>) {
  const rows = (cards: readonly CardRow[]) =>
    cards.map(([label, metric, caption, read = familyValue]) => ({
      label,
      value: read(index, metric),
      caption,
    }));

  return {
    broker: rows(SUMMARY_ROWS.broker),
    delivery: rows(SUMMARY_ROWS.delivery),
    coordination: rows(SUMMARY_ROWS.coordination),
    state: rows(SUMMARY_ROWS.state),
    failures: rows(SUMMARY_ROWS.failures),
  };
}

function familyNameMatches(familyName: string, query: string) {
  return query.length === 0 || familyName.toLowerCase().includes(query);
}

function formatLabels(labels: Readonly<Record<string, string>>) {
  const entries = Object.entries(labels).toSorted(([left], [right]) => left.localeCompare(right));

  if (entries.length === 0) {
    return "Unknown";
  }

  return entries.map(([key, value]) => `${key}="${value}"`).join(", ");
}

function buildRows(families: readonly MetricFamily[], filterValue: string): MetricsSampleRow[] {
  return families
    .filter((family) => familyNameMatches(family.name, filterValue))
    .flatMap((family) =>
      family.samples.map((sample) => ({
        family: sample.name ?? family.name,
        labels: formatLabels(sample.labels),
        type: family.type ?? "unknown",
        value: sample.value,
      })),
    );
}

function buildSummaryShortcuts(families: readonly MetricFamily[]) {
  return metricsShortcuts
    .map((shortcut) => ({
      label: shortcut.label,
      query: shortcut.query,
      count: families.filter((family) => shortcut.test(family.name.toLowerCase())).length,
    }))
    .filter((shortcut) => shortcut.count > 0);
}

function MetricsShortcuts({
  filterValue,
  setFilter,
  shortcutCards,
}: DeepReadonly<{
  readonly filterValue: string;
  readonly setFilter: (value: string) => void;
  readonly shortcutCards: ReturnType<typeof buildSummaryShortcuts>;
}>) {
  return (
    <div class="metrics-shortcuts" role="group" aria-label="Metric family shortcuts">
      <For each={shortcutCards} by={(shortcut) => shortcut.label}>
        {(shortcut) => (
          <Button
            size="sm"
            class="metrics-shortcut"
            variant={filterValue === shortcut.query ? "outline" : "ghost"}
            aria-pressed={filterValue === shortcut.query}
            onPress={() => {
              setFilter(shortcut.query);
            }}
          >
            {shortcut.label} ({formatNumber(shortcut.count)})
          </Button>
        )}
      </For>

      <Show when={filterValue}>
        <Button
          size="sm"
          class="metrics-shortcut"
          variant="ghost"
          onPress={() => {
            setFilter("");
            queueMicrotask(() => document.querySelector<HTMLElement>("#metrics-filter")?.focus());
          }}
        >
          Clear filters
        </Button>
      </Show>
    </div>
  );
}

const sampleColumns: readonly DataTableColumn<MetricsSampleRow>[] = [
  {
    id: "metric",
    header: "Metric",
    width: "60%",
    cellComponent: ({ row }) => (
      <TitledCell subtitle={row.labels}>
        <span class="metrics-family-cell">{row.family}</span>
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
    id: "value",
    header: "Value",
    width: "22%",
    cellComponent: ({ row }) => (
      <Text
        as="span"
        class="metrics-value-cell"
        font="mono"
        numeric="tabular"
        size="sm"
        title={String(row.value)}
        weight="medium"
      >
        {row.value}
      </Text>
    ),
  },
];

function sampleKey(row: MetricsSampleRow) {
  return JSON.stringify([row.family, row.labels]);
}

function updateFilter(value: string) {
  updateRouteQuery({ q: value || null });
}

function MetricSamples({ families }: { readonly families: readonly MetricFamily[] }) {
  const filter = currentRoute().query.get("q") ?? "";
  const filterValue = filter.trim().toLowerCase();
  const sampleRows = buildRows(families, filterValue);
  const sampleCount = families.reduce((sum, family) => sum + family.samples.length, 0);
  const shortcutCards = buildSummaryShortcuts(families);

  return (
    <Card padding="sm" variant="default">
      <CardHeader>
        <CardTitle titleAs="h2">Metric samples</CardTitle>
        <CardDescription role="status" aria-live="polite" aria-atomic="true">
          {sampleRows.length === 0
            ? `${formatNumber(sampleRows.length)} visible samples`
            : `Showing ${formatNumber(sampleRows.length)} of ${formatNumber(sampleCount)} samples`}
        </CardDescription>
      </CardHeader>
      <CardContent>
        <div class="metrics-toolbar">
          <div class="metrics-filter">
            <Input
              id="metrics-filter"
              aria-label="Filter metrics"
              placeholder="Search metric families"
              type="search"
              value={filter}
              onInput={(event: Readonly<Event>) => {
                updateFilter(inputValue(event));
              }}
            />
          </div>

          <MetricsShortcuts
            filterValue={filterValue}
            setFilter={updateFilter}
            shortcutCards={shortcutCards}
          />
        </div>
        {sampleRows.length === 0 ? (
          <QueryEmptyState
            title={filterValue.length > 0 ? "No matching metrics" : "No metrics available"}
            description={
              filterValue.length > 0
                ? `No metric families match "${filterValue}". Use clear filters to return to the full table.`
                : "No metric families were returned in this snapshot."
            }
          />
        ) : (
          <DataTable<MetricsSampleRow>
            ariaLabel="Metric samples"
            class="metrics-sample-data-table"
            columns={sampleColumns}
            getKey={sampleKey}
            rows={sampleRows}
          />
        )}
      </CardContent>
    </Card>
  );
}

function MetricsPayload({ raw }: { readonly raw: string }) {
  const [open, setOpen] = state(false);
  return (
    <section class="domain-section metrics-structured-payload">
      <Collapsible open={open()} onOpenChange={setOpen}>
        <div class="domain-section-header">
          <div>
            <h2>Structured payload</h2>
            <p>Exact route-family JSON snapshot for copy, diffing, and troubleshooting.</p>
          </div>
          <CollapsibleTrigger asChild>
            <Button variant="outline">View structured payload</Button>
          </CollapsibleTrigger>
        </div>
        <CollapsibleContent>
          <pre class="resource-raw">{raw}</pre>
        </CollapsibleContent>
      </Collapsible>
    </section>
  );
}

function renderLiveState(
  queueCounts: DeepReadonly<ReturnType<typeof queueMessageCounts>>,
  summaryCards: DeepReadonly<ReturnType<typeof familyCardMetrics>>,
  summaryMetricCount: number,
) {
  return (
    <section class="domain-section">
      <div class="domain-section-header">
        <div>
          <h2>Live state</h2>
        </div>
      </div>
      <div class="chart-grid">
        {queueCounts.length > 0 ? (
          <Card padding="sm" variant="default">
            <CardContent>
              <CountChart
                title="Queue messages"
                description="Pending includes ready and delayed messages. The snapshot may cover only some queues."
                headingLevel={3}
                unit="message"
                rows={queueCounts}
              />
            </CardContent>
          </Card>
        ) : null}
        {summaryCards.broker.length > 0 ? (
          <DomainMetricTable title="Broker snapshot" titleAs="h3" metrics={summaryCards.broker} />
        ) : null}

        {summaryCards.delivery.length > 0 ? (
          <DomainMetricTable
            title="Delivery activity"
            titleAs="h3"
            metrics={summaryCards.delivery}
          />
        ) : null}

        {summaryCards.coordination.length > 0 ? (
          <DomainMetricTable
            title="Coordination state"
            titleAs="h3"
            metrics={summaryCards.coordination}
          />
        ) : null}

        {summaryCards.state.length > 0 ? (
          <DomainMetricTable title="Durable surfaces" titleAs="h3" metrics={summaryCards.state} />
        ) : null}

        {summaryCards.failures.length > 0 ? (
          <DomainMetricTable
            title="Failure counters"
            titleAs="h3"
            metrics={summaryCards.failures}
          />
        ) : null}
      </div>
      {summaryMetricCount === 0 && queueCounts.length === 0 ? (
        <QueryCompactEmptyState
          title="No known summary metrics"
          description="The snapshot has samples, but none match the summary gauges on this page. Use the sample filter below."
        />
      ) : null}
    </section>
  );
}

export default function MetricsPage() {
  const metrics = createMetricsOverviewQuery();
  const data = metrics.data;
  const familyIndex = data ? buildFamilyIndex(data.families) : null;
  const queueCounts = familyIndex ? queueMessageCounts(familyIndex) : [];
  const snapshotSummary = familyIndex ? summarizeSnapshot(familyIndex) : null;
  const rawSummaryCards = familyIndex ? familyCardMetrics(familyIndex) : emptySummaryCards;
  const summaryCards = {
    broker: rawSummaryCards.broker.filter((metric) => metric.value !== "--"),
    coordination: rawSummaryCards.coordination.filter((metric) => metric.value !== "--"),
    delivery: rawSummaryCards.delivery.filter((metric) => metric.value !== "--"),
    failures: rawSummaryCards.failures.filter((metric) => metric.value !== "--"),
    state: rawSummaryCards.state.filter((metric) => metric.value !== "--"),
  };
  const summaryMetricCount = Object.values(summaryCards).reduce(
    (sum, metricsForCategory) => sum + metricsForCategory.length,
    0,
  );
  const headerStatus: { label: string; tone: MetricsHeaderTone } = snapshotSummary
    ? {
        label: metrics.refreshing ? "Refreshing" : metrics.stale ? "Stale" : snapshotSummary.label,
        tone: metrics.refreshing ? "info" : metrics.stale ? "warning" : snapshotSummary.tone,
      }
    : metrics.error
      ? {
          label: "Unavailable",
          tone: "danger",
        }
      : {
          label: metrics.refreshing ? "Refreshing" : metrics.stale ? "Stale" : "Loading",
          tone: metrics.refreshing ? "info" : metrics.stale ? "warning" : "info",
        };

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow="Metrics inspection"
          title="Metrics explorer"
          primaryAction={{
            busy: metrics.refreshing,
            disabled: metrics.refreshing,
            label: "Refresh metrics",
            onPress: () => void metrics.refresh(),
          }}
          status={headerStatus}
        />

        <Show when={!data && metrics.loading}>
          <QueryLoadingState layout="metrics" description="Loading metrics snapshot..." />
        </Show>

        <Show when={!data && metrics.error}>
          <QueryErrorState
            title="Unable to load metrics snapshot"
            error={metrics.error}
            onRetry={() => void metrics.refresh()}
          />
        </Show>

        {renderUnansweredNote(data?.unanswered)}

        <Show when={data}>
          {(loaded) => (
            <Block direction="column" gap="sm">
              {renderLiveState(queueCounts, summaryCards, summaryMetricCount)}

              <MetricSamples families={loaded.families} />

              <MetricsPayload raw={loaded.raw} />
            </Block>
          )}
        </Show>
      </Block>
    </DomainPageFrame>
  );
}
