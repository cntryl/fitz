import { Show } from "@askrjs/askr/control";
import {
  Badge,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@askrjs/themes/components";
import { QueryErrorState, QueryLoadingState } from "@/components/shared/query-state";
import { badgeVariant, stateLabel } from "@/features/topology/topology-view";
import { createBrokerIncidentQuery, createBrokerLanesQuery } from "./broker-incident-query";
import { laneReasons, lanesUnderPressure } from "./broker-lanes";

/**
 * The incident summary of the whole broker. The rest of the page shows one
 * route family, so only operators who may see every family get this section.
 */
export default function BrokerIncident() {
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
        <Show when={!incident.data && incident.error}>
          <QueryErrorState
            title="Unable to load broker diagnostics"
            error={incident.error}
            onRetry={() => incident.refresh()}
          />
        </Show>
        <Show when={incident.data}>
          {(summary) => (
            <div class="diagnostics-summary-card">
              <Badge variant={badgeVariant(summary.severity)}>{summary.severity}</Badge>
              <strong>{summary.title}</strong>
              <span>{summary.explanation}</span>
            </div>
          )}
        </Show>
        <Show when={!lanes.data && lanes.error}>
          <QueryErrorState
            title="Unable to load broker lanes"
            error={lanes.error}
            onRetry={() => lanes.refresh()}
          />
        </Show>
        <Show when={lanes.data}>
          {(all) => (
            <ul aria-label="Broker lanes under pressure">
              {lanesUnderPressure(all).map((lane) => (
                <li key={lane.id}>
                  <Badge variant={badgeVariant(lane.state)}>{stateLabel(lane.state)}</Badge>
                  <strong>{lane.title}</strong>
                  <span>{laneReasons(lane).join("; ")}</span>
                </li>
              ))}
            </ul>
          )}
        </Show>
      </CardContent>
    </Card>
  );
}
