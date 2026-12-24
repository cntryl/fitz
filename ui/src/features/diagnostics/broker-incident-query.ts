import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { apiv1, type GlobalTroubleshootingDiagnostics, type MessagingTopology } from "@/adapters";
import { unwrapResponse } from "@/shared/errors/api";

const troubleshootingQueries = queryScope("troubleshooting");

export const BROKER_INCIDENT_KEY = troubleshootingQueries.key("broker");

const brokerIncidentQuery = defineQuery<
  Record<string, never>,
  GlobalTroubleshootingDiagnostics["incident_summary"]
>({
  key: () => BROKER_INCIDENT_KEY,
  fetch: async (_, { signal }) =>
    unwrapResponse(
      await apiv1.getGlobalTroubleshootingGuidance({ signal }),
      "Unable to load broker troubleshooting",
    ).incident_summary,
});

export function createBrokerIncidentQuery() {
  return createQuery(brokerIncidentQuery, {});
}

export const BROKER_LANES_KEY = troubleshootingQueries.key("broker-lanes");

const brokerLanesQuery = defineQuery<Record<string, never>, MessagingTopology["lanes"]>({
  key: () => BROKER_LANES_KEY,
  fetch: async (_, { signal }) =>
    unwrapResponse(await apiv1.getMessagingTopology({ signal }), "Unable to load broker topology")
      .lanes,
});

export function createBrokerLanesQuery() {
  return createQuery(brokerLanesQuery, {});
}
