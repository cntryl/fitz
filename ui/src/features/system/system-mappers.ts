import type { GlobalStats } from "@/adapters";
import type { SystemOverview } from "./system-models";
import { isPresent } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";

function normalizeMetricsValue(value: unknown) {
  if (typeof value === "string") {
    return value;
  }

  if (!isPresent(value)) {
    return "";
  }

  if (typeof value === "number" || typeof value === "boolean" || typeof value === "bigint") {
    return `${value}`;
  }

  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return "";
  }
}

function mapSystemDomains(
  domains: DeepReadonly<GlobalStats["domains"]>,
): SystemOverview["domains"] {
  return {
    kv: {
      commitsFailedTotal: domains.kv.commits_failed_total,
      invalidTransactionRejectsTotal: domains.kv.invalid_transaction_rejects_total,
      operationsPerSecond: domains.kv.operations_per_second,
      transactionsActive: domains.kv.transactions_active,
    },
    lease: {
      acquireTimeoutsTotal: domains.lease.acquire_timeouts_total,
      failureTotal: domains.lease.failure_total,
      forcedReleasesTotal: domains.lease.forced_releases_total,
      invalidTokenRejectsTotal: domains.lease.invalid_token_rejects_total,
      leasesActive: domains.lease.leases_active,
      oldestLeaseAgeSeconds: domains.lease.oldest_lease_age_seconds,
      operationsPerSecond: domains.lease.operations_per_second,
      requestsTotal: domains.lease.requests_total,
      successTotal: domains.lease.success_total,
      waiterDepth: domains.lease.waiter_depth,
    },
    notice: {
      deliveryDropsTotal: domains.notice.delivery_drops_total,
      failureTotal: domains.notice.failure_total,
      publishesPerSecond: domains.notice.publishes_per_second,
      requestsTotal: domains.notice.requests_total,
      successTotal: domains.notice.success_total,
      subscriptionsActive: domains.notice.subscriptions_active,
      unsubscribesTotal: domains.notice.unsubscribes_total,
      wildcardLimitRejectsTotal: domains.notice.wildcard_limit_rejects_total,
    },
    queue: {
      inflightActive: domains.queue.inflight_active,
      messagesDeadLettered: domains.queue.messages_dead_lettered,
      messagesDelayed: domains.queue.messages_delayed,
      messagesPending: domains.queue.messages_pending,
      messagesReady: domains.queue.messages_ready,
      operationsPerSecond: domains.queue.operations_per_second,
    },
    rpc: {
      acksRejectedWrongWorkerTotal: domains.rpc.acks_rejected_wrong_worker_total,
      backpressureRejectsTotal: domains.rpc.backpressure_rejects_total,
      duplicateCorrelationRejectsTotal: domains.rpc.duplicate_correlation_rejects_total,
      failureTotal: domains.rpc.failure_total,
      invalidSequenceErrorsDroppedTotal: domains.rpc.invalid_sequence_errors_dropped_total,
      invalidSequenceErrorsForwardedTotal: domains.rpc.invalid_sequence_errors_forwarded_total,
      invalidSequenceResponsesTotal: domains.rpc.invalid_sequence_responses_total,
      operationsPerSecond: domains.rpc.operations_per_second,
      pendingRoutesActive: domains.rpc.pending_routes_active,
      requestTimeoutsTotal: domains.rpc.request_timeouts_total,
      requestsPending: domains.rpc.requests_pending,
      requestsTotal: domains.rpc.requests_total,
      responsesDroppedClosedCallerTotal: domains.rpc.responses_dropped_closed_caller_total,
      responsesMissingPendingTotal: domains.rpc.responses_missing_pending_total,
      successTotal: domains.rpc.success_total,
      wrongWorkerRejectsTotal: domains.rpc.wrong_worker_rejects_total,
      workersRegistered: domains.rpc.workers_registered,
    },
    schedule: {
      ackFailuresTotal: domains.schedule.ack_failures_total,
      cancelPersistenceFailuresTotal: domains.schedule.cancel_persistence_failures_total,
      createPersistenceFailuresTotal: domains.schedule.create_persistence_failures_total,
      executionsPerMinute: domains.schedule.executions_per_minute,
      notifyFailuresTotal: domains.schedule.notify_failures_total,
      overdueNormalizationsTotal: domains.schedule.overdue_normalizations_total,
      pendingFireClaims: domains.schedule.pending_fire_claims,
      schedulesActive: domains.schedule.schedules_active,
      subscriptionsActive: domains.schedule.subscriptions_active,
      upsertPersistenceFailuresTotal: domains.schedule.upsert_persistence_failures_total,
    },
    stream: {
      appendConflictsTotal: domains.stream.append_conflicts_total,
      failureTotal: domains.stream.failure_total,
      eventsTotal: domains.stream.events_total,
      notifyDropsTotal: domains.stream.notify_drops_total,
      operationsPerSecond: domains.stream.operations_per_second,
      requestsTotal: domains.stream.requests_total,
      successTotal: domains.stream.success_total,
      streamsActive: domains.stream.streams_active,
      subscriptionsActive: domains.stream.subscriptions_active,
    },
  };
}

export function mapSystemOverview(
  stats: DeepReadonly<GlobalStats>,
  metricsValue: unknown,
): SystemOverview {
  const raw = normalizeMetricsValue(metricsValue);
  const lines = raw
    .split(/\r?\n/u)
    .map((line) => line.trimEnd())
    .filter((line) => line.length > 0);

  return {
    broker: {
      connections: stats.broker.connections,
      messagesPerSecond: stats.broker.messages_per_second,
      realms: stats.broker.realms,
      sessions: stats.broker.sessions,
      uptimeSeconds: stats.broker.uptime_seconds,
    },
    diagnostics: stats.diagnostics,
    unavailableFields: stats.unavailable_fields ?? [],
    domains: mapSystemDomains(stats.domains),
    fetchedAt: new Date().toISOString(),
    metrics: {
      raw,
      lines: lines.slice(0, 8),
      lineCount: lines.length,
    },
  };
}
