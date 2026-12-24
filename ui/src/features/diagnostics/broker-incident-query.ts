import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { apiv1, type GlobalTroubleshootingDiagnostics, type MessagingTopology } from "@/adapters";
import { unwrapResponse } from "@/shared/errors/api";

const troubleshootingQueries = queryScope("troubleshooting");

export const BROKER_INCIDENT_KEY = troubleshootingQueries.key("broker");

const brokerIncidentQuery = defineQuery<
  Record<string, never>,
  Pick<GlobalTroubleshootingDiagnostics, "incident_summary" | "unanswered">
>({
  key: () => BROKER_INCIDENT_KEY,
  fetch: async (_, { signal }) => {
    const { incident_summary, unanswered } = unwrapResponse(
      await apiv1.getGlobalTroubleshootingGuidance({ signal }),
      "Unable to load broker troubleshooting",
    );
    return { incident_summary, unanswered };
  },
});

export function createBrokerIncidentQuery() {
  return createQuery(brokerIncidentQuery, {});
}

export const BROKER_LANES_KEY = troubleshootingQueries.key("broker-lanes");

const brokerLanesQuery = defineQuery<
  Record<string, never>,
  Pick<MessagingTopology, "lanes" | "unanswered">
>({
  key: () => BROKER_LANES_KEY,
  fetch: async (_, { signal }) => {
    const { lanes, unanswered } = unwrapResponse(
      await apiv1.getMessagingTopology({ signal }),
      "Unable to load broker topology",
    );
    return { lanes, unanswered };
  },
});

export function createBrokerLanesQuery() {
  return createQuery(brokerLanesQuery, {});
}
