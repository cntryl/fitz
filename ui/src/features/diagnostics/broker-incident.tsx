import { Show } from "@askrjs/askr/control";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@askrjs/themes/components";
import { QueryLoadingState } from "@/components/shared/query-state";
import { badgeVariant, stateLabel } from "@/features/topology/topology-view";
import { formatUnknownError } from "@/shared/errors/format";
import { createBrokerIncidentQuery, createBrokerLanesQuery } from "./broker-incident-query";
import { laneReasons, lanesUnderPressure } from "./broker-lanes";
import { isPresent } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";
import { renderUnansweredNote, unsaidUnanswered } from "@/components/shared/unanswered-note";
import type { Unanswered } from "@/shared/unanswered";

/** Names the part that failed and gives the broker's reason, also over older values. */
function BrokerFailure({
  errors,
  onRetry,
  stale,
  title,
}: {
  readonly errors: readonly unknown[];
  readonly onRetry: () => void;
  readonly stale: boolean;
  readonly title: string;
}) {
  const reasons = errors
    .filter(Boolean)
    .map((value) => formatUnknownError(value))
    .filter((reason, index, all) => all.indexOf(reason) === index)
    .join("; ");

  return (
    <Alert
      variant="danger"
      title={title}
      description={stale ? `${reasons}. What is shown is from the last successful load.` : reasons}
      actions={
        <Button variant="outline" onPress={onRetry}>
          Retry
        </Button>
      }
    />
  );
}

function BrokerLanes({
  lanes,
}: DeepReadonly<{ readonly lanes: ReturnType<typeof lanesUnderPressure> }>) {
  if (lanes.length === 0) return <p class="domain-muted">No broker lane is under pressure.</p>;

  return (
    <ul aria-label="Broker lanes under pressure">
      {lanes.map((lane) => (
        <li key={lane.id}>
          <Badge variant={badgeVariant(lane.state)}>{stateLabel(lane.state)}</Badge>
          <strong>{lane.title}</strong>
          <span>{laneReasons(lane).join("; ")}</span>
        </li>
      ))}
    </ul>
  );
}

/**
 * The incident summary of the whole broker. The rest of the page shows one
 * route family, so only operators who may see every family get this section.
 */
export default function BrokerIncident({ said }: { readonly said?: Unanswered }) {
  const incident = createBrokerIncidentQuery();
  const lanes = createBrokerLanesQuery();

  return (
    <Card padding="sm" variant="default">
      <CardHeader>
        <CardTitle titleAs="h2">Whole broker</CardTitle>
        <CardDescription>
          Across all Route Families, including what no single family can show.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <Show when={!incident.data && incident.loading}>
          <QueryLoadingState description="Loading broker diagnostics..." />
        </Show>
        <Show when={incident.error && lanes.error}>
          <BrokerFailure
            title="Unable to load broker diagnostics"
            errors={[incident.error, lanes.error]}
            stale={isPresent(incident.data) || isPresent(lanes.data)}
            onRetry={() => {
              void incident.refresh();
              void lanes.refresh();
            }}
          />
        </Show>
        <Show when={incident.error && !lanes.error}>
          <BrokerFailure
            title="Unable to load the broker incident summary"
            errors={[incident.error]}
            stale={Boolean(incident.data)}
            onRetry={() => void incident.refresh()}
          />
        </Show>
        {renderUnansweredNote(
          unsaidUnanswered(incident.data?.unanswered, said),
          unsaidUnanswered(lanes.data?.unanswered, said),
        )}
        <Show when={incident.data}>
          {({ incident_summary: summary }) => (
            <div class="diagnostics-summary-card">
              <Badge variant={badgeVariant(summary.severity)}>{summary.severity}</Badge>
              <strong>{summary.title}</strong>
              <span>{summary.explanation}</span>
            </div>
          )}
        </Show>
        <Show when={lanes.error && !incident.error}>
          <BrokerFailure
            title="Unable to load broker lanes"
            errors={[lanes.error]}
            stale={Boolean(lanes.data)}
            onRetry={() => void lanes.refresh()}
          />
        </Show>
        <Show when={lanes.data}>
          {(all) => <BrokerLanes lanes={lanesUnderPressure(all.lanes)} />}
        </Show>
      </CardContent>
    </Card>
  );
}
