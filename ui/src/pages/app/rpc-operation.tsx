import { Show } from "@askrjs/askr/control";
import { currentRoute } from "@askrjs/askr/router";
import { Badge, Block } from "@askrjs/themes/components";
import DataTable, { type DataTableColumn } from "@/components/shared/data-table";
import CountChart from "@/components/shared/count-chart";
import DomainDataSection from "@/components/shared/domain-data-section";
import DomainHeader from "@/components/shared/domain-header";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import DomainFacts from "@/components/shared/domain-facts";
import { queryHeaderStatus } from "@/components/shared/query-header-status";
import {
  QueryCompactEmptyState,
  QueryErrorState,
  QueryLoadingState,
  QueryRefreshingState,
} from "@/components/shared/query-state";
import TitledCell from "@/components/shared/titled-cell";
import type { RpcCallObservation } from "@/adapters";
import { createRpcOperationQuery } from "@/features/rpc/rpc-query";
import { formatDisplayValue, formatNumber, formatTimestamp } from "@/shared/format";
import { routeNames } from "@/shared/navigation/route-names";
import { hasText, isPresent } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";

function parseLimit(value: string | null) {
  const parsed = Number(value ?? 50);
  return Number.isFinite(parsed) ? Math.max(1, Math.min(100, Math.floor(parsed))) : 50;
}

function formatLatency(value: number | null | undefined) {
  return isPresent(value) ? `${formatNumber(value)} ms` : "--";
}

function formatObservationState(value: string) {
  return value
    .split("_")
    .filter(Boolean)
    .map((part) => `${part[0]?.toUpperCase() ?? ""}${part.slice(1)}`)
    .join(" ");
}

function formatObservedAt(row: Readonly<RpcCallObservation>) {
  if (hasText(row.submitted_at)) return `Submitted ${formatTimestamp(row.submitted_at)}`;
  if (hasText(row.registered_at)) return `Registered ${formatTimestamp(row.registered_at)}`;
  return "Observed at --";
}

// Timing and worker fold under each value so the table never scrolls sideways.
const callColumns: readonly DataTableColumn<RpcCallObservation>[] = [
  {
    id: "correlation",
    header: "Correlation",
    width: "64%",
    cellComponent: ({ row }) => (
      <TitledCell
        title={row.correlation_id ?? undefined}
        subtitle={`${formatObservedAt(row)} · worker ${row.worker_session_id ?? "--"}`}
      >
        {row.correlation_id ?? "--"}
      </TitledCell>
    ),
  },
  {
    id: "state",
    header: "State",
    width: "36%",
    cellComponent: ({ row }) => (
      <TitledCell
        subtitle={`age ${row.age_seconds === null ? "--" : `${formatNumber(row.age_seconds)}s`}`}
      >
        {formatObservationState(row.state)}
      </TitledCell>
    ),
  },
];

function RpcCallEvidenceList(
  props: DeepReadonly<{ readonly rows: readonly RpcCallObservation[] }>,
) {
  return (
    <DataTable<RpcCallObservation>
      ariaLabel="Live call evidence"
      class="domain-resource-data-table"
      columns={callColumns}
      getKey={(row, index) =>
        row.correlation_id ??
        (hasText(row.worker_session_id)
          ? JSON.stringify([row.worker_session_id, row.registered_at])
          : "anonymous-" + index)
      }
      rows={props.rows}
    />
  );
}

export default function RpcOperationPage() {
  const route = currentRoute();
  const { realm, area, resource, operation } = routeNames(route);
  const limit = parseLimit(route.query.get("limit"));
  const query = createRpcOperationQuery({ area, limit, operation, realm, resource });
  const data = query.data;
  const detail = data?.detail;
  const rows = data?.calls.observations ?? [];

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow="RPC operation"
          title={operation}
          description={`${realm} / ${area} / ${resource}`}
          primaryAction={{
            busy: query.refreshing,
            disabled: query.refreshing,
            label: "Refresh operation",
            onPress: () => void query.refresh(),
          }}
          status={queryHeaderStatus(
            query,
            (detail?.requests_pending ?? 0) > 0 ? { label: "Pending calls", tone: "info" } : {},
          )}
        />
        <Show when={!data && query.loading}>
          <QueryLoadingState layout="detail" factCount={3} description="Loading RPC operation..." />
        </Show>
        <Show when={!data && query.error}>
          <QueryErrorState
            title="Unable to load RPC operation"
            error={query.error}
            onRetry={() => void query.refresh()}
          />
        </Show>
        <Show when={detail}>
          {(loaded) => (
            <Block direction="column" gap="sm">
              <Show when={query.refreshing}>
                <QueryRefreshingState description="Refreshing RPC operation..." />
              </Show>
              <DomainFacts
                id="rpc-operation-facts"
                title="Current route"
                items={[
                  { label: "Pending calls", value: formatNumber(loaded.requests_pending) },
                  {
                    label: "Matching worker registrations",
                    value: formatNumber(loaded.workers_registered),
                  },
                  {
                    label: "Slowest worker average",
                    value:
                      loaded.workers_registered === 0
                        ? "--"
                        : formatLatency(loaded.slowest_worker_average_latency_ms),
                  },
                ]}
              />
              <details class="domain-evidence-disclosure">
                <summary>Worker averages and handled counts</summary>
                <CountChart
                  title="Workers by average latency"
                  description="The under 5 ms group includes workers that have not handled a request."
                  headingLevel={2}
                  unit="worker"
                  rows={[
                    { label: "Under 5 ms", count: loaded.worker_latency_buckets.under_5ms },
                    { label: "5 to <25 ms", count: loaded.worker_latency_buckets.under_25ms },
                    { label: "25 to <100 ms", count: loaded.worker_latency_buckets.under_100ms },
                    {
                      label: "100 ms and over",
                      count: loaded.worker_latency_buckets.over_100ms,
                      tone: "warning",
                    },
                  ]}
                />
                <p title="Wildcard registrations prevent exact operation attribution.">
                  Handled by exact live workers{" "}
                  <strong>
                    {formatDisplayValue(loaded.requests_handled_by_live_workers ?? "--")}
                  </strong>
                </p>
              </details>
              <DomainDataSection
                id="rpc-live-call-evidence"
                title="Live call evidence"
                actions={
                  data && rows.length >= data.calls.limit ? (
                    <Badge variant="warning">Observation sample reached {data.calls.limit}</Badge>
                  ) : undefined
                }
              >
                <Show when={rows.length === 0} fallback={<RpcCallEvidenceList rows={rows} />}>
                  <QueryCompactEmptyState
                    title="No live calls"
                    description="No live RPC call evidence is currently visible."
                  />
                </Show>
              </DomainDataSection>
            </Block>
          )}
        </Show>
      </Block>
    </DomainPageFrame>
  );
}
