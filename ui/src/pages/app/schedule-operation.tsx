import { state } from "@askrjs/askr";
import { For, Show } from "@askrjs/askr/control";
import { currentRoute } from "@askrjs/askr/router";
import { Table, TableBody, TableCell, TableHead, TableHeaderCell, TableRow } from "@askrjs/ui";
import { Badge, Block } from "@askrjs/themes/components";
import type { ScheduleMissedObservation } from "@/adapters";
import DomainHeader from "@/components/shared/domain-header";
import DomainDataSection from "@/components/shared/domain-data-section";
import DomainFacts from "@/components/shared/domain-facts";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import { queryHeaderStatus } from "@/components/shared/query-header-status";
import {
  QueryEmptyState,
  QueryErrorState,
  QueryLoadingState,
  QueryRefreshingState,
} from "@/components/shared/query-state";
import { formatScheduleTimestamp, scheduleTimingMetric } from "@/features/schedule/schedule-format";
import { createScheduleOperationQuery } from "@/features/schedule/schedule-query";
import { createRunScheduleNowMutation } from "@/features/schedule/schedule-mutation";
import ScheduleRunNowDialog from "@/features/schedule/schedule-run-now-dialog";
import ScheduleRunNowResult from "@/features/schedule/schedule-run-now-result";
import TitledCell from "@/components/shared/titled-cell";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";
import { formatDurationSeconds, formatTimestamp } from "@/shared/format";
import { routeNames } from "@/shared/navigation/route-names";
import type { DeepReadonly } from "@/shared/types";
import type { ScheduleExecutionObservation } from "@/adapters";

const RESOURCE_SCHEDULE_LIMIT = 100;

function MissedRows(props: DeepReadonly<{ readonly rows: readonly ScheduleMissedObservation[] }>) {
  return (
    <Show
      when={props.rows.length > 0}
      fallback={
        <QueryEmptyState description="No pending or missed handoff claims matched this schedule." />
      }
    >
      <div id="schedule-missed-handoffs" class="domain-table-wrap">
        <Table>
          <TableHead>
            <TableRow>
              <TableHeaderCell>Fire at</TableHeaderCell>
              <TableHeaderCell>Age</TableHeaderCell>
              <TableHeaderCell>Status</TableHeaderCell>
            </TableRow>
          </TableHead>
          <TableBody>
            <For each={props.rows} by={(row) => row.fire_ms}>
              {(row) => (
                <TableRow>
                  <TableCell>
                    <TitledCell
                      subtitle={`Claimed ${formatTimestamp(row.claimed_at)} · ${row.delivery_mode}`}
                    >
                      {formatTimestamp(row.fire_at)}
                    </TitledCell>
                  </TableCell>
                  <TableCell>{formatDurationSeconds(row.age_seconds)}</TableCell>
                  <TableCell>{row.status}</TableCell>
                </TableRow>
              )}
            </For>
          </TableBody>
        </Table>
      </div>
    </Show>
  );
}

function renderTiming(
  scheduleRow: Readonly<ScheduleExecutionObservation> | undefined,
  pendingCount: number,
  missedTruncated: boolean,
) {
  const timingMetric = scheduleTimingMetric(scheduleRow?.next_run);

  return (
    <DomainFacts
      id="schedule-operation-timing"
      title="Schedule timing"
      items={[
        { label: "Cron", value: scheduleRow?.cron ?? "unset" },
        {
          label: timingMetric.label,
          value: timingMetric.value,
          title: timingMetric.caption,
        },
        { label: "Delivery mode", value: scheduleRow?.delivery_mode ?? "--" },
        { label: "Last handoff", value: formatScheduleTimestamp(scheduleRow?.last_run) },
        {
          label: "Pending handoffs",
          value: missedTruncated ? `${pendingCount}+` : pendingCount,
          title: missedTruncated ? "Observation list reached the API cap" : undefined,
        },
      ]}
    />
  );
}

function renderMissedHandoffs(
  missedRows: DeepReadonly<ScheduleMissedObservation[]>,
  missedTruncated: boolean,
) {
  return (
    <DomainDataSection
      id="schedule-missed-handoffs-section"
      title="Pending and missed handoffs"
      actions={
        missedTruncated ? (
          <Badge variant="warning">Observation sample reached {RESOURCE_SCHEDULE_LIMIT}</Badge>
        ) : undefined
      }
    >
      <MissedRows rows={missedRows} />
    </DomainDataSection>
  );
}

export default function ScheduleOperationPage() {
  const route = currentRoute();
  const { area, realm, resource, operation } = routeNames(route);
  const ref = { area, realm, resource, operation };
  const query = createScheduleOperationQuery({
    ...ref,
    limit: RESOURCE_SCHEDULE_LIMIT,
  });
  const data = query.data;
  const scheduleRow = data?.executionObservations.observations[0];
  const missedRows = data?.missedHandoffs.observations ?? [];
  const missedTruncated = missedRows.length >= RESOURCE_SCHEDULE_LIMIT;
  const [runNowOpen, setRunNowOpen] = state(false);
  const runNow = createRunScheduleNowMutation({ ...ref, routeFamily: currentRouteFamilySegment() });

  async function confirmRun() {
    if (runNow.pending) return;
    try {
      await runNow.execute();
      setRunNowOpen(false);
    } catch {
      // Keep the confirmation open with the mutation error for retry.
    }
  }

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow="Schedule"
          title={operation}
          primaryAction={{
            busy: runNow.pending,
            disabled: runNow.pending || !scheduleRow,
            label: runNow.pending ? "Running…" : "Run now",
            onPress: () => {
              setRunNowOpen(true);
            },
          }}
          secondaryAction={{
            busy: query.refreshing,
            disabled: query.refreshing || runNow.pending,
            label: "Refresh schedule",
            onPress: () => void query.refresh(),
          }}
          status={queryHeaderStatus(
            query,
            scheduleRow
              ? { label: scheduleRow.status, tone: "info" }
              : { label: "No observations", tone: "warning" },
          )}
        />

        <Show when={!data && query.loading}>
          <QueryLoadingState layout="detail" factCount={5} description="Loading schedule..." />
        </Show>

        <Show when={!data && query.error}>
          <QueryErrorState
            title="Unable to load schedule"
            error={query.error}
            onRetry={() => void query.refresh()}
          />
        </Show>

        <Show when={data}>
          <Block direction="column" gap="sm">
            <Show when={query.refreshing}>
              <QueryRefreshingState description="Refreshing schedule..." />
            </Show>

            {renderTiming(scheduleRow, missedRows.length, missedTruncated)}

            <Block direction="row" gap="sm">
              <ScheduleRunNowResult result={runNow.result} />
            </Block>

            {renderMissedHandoffs(missedRows, missedTruncated)}
          </Block>
        </Show>
        <ScheduleRunNowDialog
          open={runNowOpen()}
          actionPending={runNow.pending}
          actionError={runNow.error}
          routeLabel={`schedule://${realm}/${area}/${resource}/${operation}`}
          onOpenChange={(open) => {
            if (runNow.pending) return;
            if (!open && runNow.error) runNow.reset();
            setRunNowOpen(open);
          }}
          onRunAction={() => void confirmRun()}
        />
      </Block>
    </DomainPageFrame>
  );
}
