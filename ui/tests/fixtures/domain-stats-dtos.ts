/** Admin API answers per domain and the models they must map to. */
import type { mapQueueStats } from "@/features/queue/queue-mappers";
import type {
  mapQueueInflight,
  mapQueueResourceComparison,
  mapQueueResourceDetail,
  mapQueueResourceTimeline,
} from "@/features/queue/queue-resource-mappers";
import type { mapKvStats } from "@/features/kv/kv-mappers";
import type { mapLeaseStats } from "@/features/lease/lease-mappers";
import type { mapNoticeStats } from "@/features/notice/notice-mappers";
import type { mapRpcStats } from "@/features/rpc/rpc-mappers";
import type { mapScheduleStats } from "@/features/schedule/schedule-mappers";
import type { mapStreamStats } from "@/features/stream/stream-mappers";
import { healthyDiagnostics } from "./topology";

export const queueStatsDto: Parameters<typeof mapQueueStats>[0] = {
  completes_total: 5,
  diagnostics: healthyDiagnostics,
  enqueues_total: 6,
  extends_total: 7,
  failure_total: 8,
  inflight_active: 8,
  messages_dead_lettered: 9,
  messages_delayed: 10,
  messages_pending: 11,
  messages_ready: 12,
  oldest_backlog_age_seconds: 14,
  oldest_message_age_seconds: 13,
  backlog_age_buckets: {
    under_1m: 1,
    under_5m: 2,
    under_15m: 3,
    over_15m: 4,
  },
  delay_age_buckets: {
    under_1m: 0,
    under_5m: 1,
    under_15m: 2,
    over_15m: 3,
  },
  operations_per_second: 13.5,
  notify_drops_total: 14,
  dead_letter_transitions_total: 16,
  complete_rejected_total: 17,
  redeliveries_total: 15,
  releases_total: 10,
  requests_total: 11,
  reserves_total: 12,
  success_total: 13,
};

export const queueStatsModel = {
  inflightActive: 8,
  messagesDeadLettered: 9,
  messagesDelayed: 10,
  messagesPending: 11,
  messagesReady: 12,
  oldestBacklogAgeSeconds: 14,
  operationsPerSecond: 13.5,
};

export const queueResourceDetailDto: Parameters<typeof mapQueueResourceDetail>[0] = {
  area: "a",
  complete_success_total: 4,
  diagnostics: healthyDiagnostics,
  enqueue_success_total: 9,
  in_rate_per_second: 1.25,
  messages_dead_lettered: 2,
  messages_delayed: 3,
  messages_inflight: 4,
  messages_ready: 5,
  messages_total: 6,
  oldest_message_age_seconds: 7,
  oldest_backlog_age_seconds: 8,
  backlog_age_buckets: {
    under_1m: 1,
    under_5m: 1,
    under_15m: 1,
    over_15m: 0,
  },
  delay_age_buckets: {
    under_1m: 0,
    under_5m: 1,
    under_15m: 0,
    over_15m: 0,
  },
  realm: "r",
  resource: "q",
  out_rate_per_second: 0.75,
  status: "falling_behind",
  subscriptions_active: 2,
};

export const queueResourceDetailModel = {
  area: "a",
  realm: "r",
  resource: "q",
  completeSuccessTotal: 4,
  enqueueSuccessTotal: 9,
  inRatePerSecond: 1.25,
  messagesReady: 5,
  messagesInflight: 4,
  messagesDelayed: 3,
  messagesDeadLettered: 2,
  messagesTotal: 6,
  oldestBacklogAgeSeconds: 8,
  oldestMessageAgeSeconds: 7,
  outRatePerSecond: 0.75,
  status: "falling_behind",
  subscriptionsActive: 2,
};

export const queueResourceTimelineDto: Parameters<typeof mapQueueResourceTimeline>[0] = {
  area: "a",
  derived: true,
  diagnostics: healthyDiagnostics,
  domain: "queue",
  events: [
    {
      age_seconds: 12,
      area: "a",
      attempts: 2,
      correlation_id: "corr-1",
      domain: "queue",
      family: 4,
      kind: "retry",
      message_id: 77,
      observed_at: "2026-05-04T12:00:00Z",
      operation: "enqueue",
      owner_session: "owner-1",
      realm: "r",
      resource: "q",
      summary: "Message retried after delay",
      worker_session: "worker-1",
    },
  ],
  family: 4,
  limit: 8,
  realm: "r",
  resource: "q",
};

export const queueResourceTimelineModel = {
  area: "a",
  derived: true,
  events: [
    {
      ageSeconds: 12,
      area: "a",
      attempts: 2,
      correlationId: "corr-1",
      kind: "retry",
      messageId: 77,
      observedAt: "2026-05-04T12:00:00Z",
      operation: "enqueue",
      ownerSession: "owner-1",
      realm: "r",
      resource: "q",
      summary: "Message retried after delay",
      workerSession: "worker-1",
    },
  ],
  limit: 8,
  realm: "r",
  resource: "q",
};

export const queueResourceComparisonDto: Parameters<typeof mapQueueResourceComparison>[0] = {
  comparison_mode: "resource",
  derived: true,
  delta: {
    backlog: 4,
    dead_letters: 1,
    delayed: -2,
    inflight: 3,
    ready: -5,
    recent_transition_count: 6,
    waiters: 7,
  },
  domain: "queue",
  left: {
    diagnostics: healthyDiagnostics,
    metrics: {
      backlog: 10,
      dead_letters: 2,
      delayed: 3,
      inflight: 4,
      ready: 5,
      recent_transition_count: 6,
      waiters: 7,
    },
    scope: {
      area: "a",
      family: 2,
      realm: "r",
      resource: "q",
    },
  },
  right: {
    diagnostics: healthyDiagnostics,
    metrics: {
      backlog: 6,
      dead_letters: 1,
      delayed: 5,
      inflight: 1,
      ready: 10,
      recent_transition_count: 0,
      waiters: 0,
    },
    scope: {
      area: "b",
      family: null,
      realm: "r2",
      resource: "q2",
    },
  },
  summary: "Queue pressure is higher on the left snapshot",
};

export const queueResourceComparisonModel = {
  comparisonMode: "resource",
  derived: true,
  delta: {
    ageSeconds: null,
    backlog: 4,
    deadLetters: 1,
    delayed: -2,
    inflight: 3,
    ready: -5,
    recentTransitionCount: 6,
    waiters: 7,
  },
  left: {
    metrics: {
      ageSeconds: null,
      backlog: 10,
      deadLetters: 2,
      delayed: 3,
      inflight: 4,
      ready: 5,
      recentTransitionCount: 6,
      waiters: 7,
    },
    scope: {
      area: "a",
      family: 2,
      realm: "r",
      resource: "q",
    },
  },
  right: {
    metrics: {
      ageSeconds: null,
      backlog: 6,
      deadLetters: 1,
      delayed: 5,
      inflight: 1,
      ready: 10,
      recentTransitionCount: 0,
      waiters: 0,
    },
    scope: {
      area: "b",
      family: null,
      realm: "r2",
      resource: "q2",
    },
  },
  summary: "Queue pressure is higher on the left snapshot",
};

export const queueInflightDto: Parameters<typeof mapQueueInflight>[0] = {
  area: "a",
  attempts: 8,
  expires_at: "2026-05-04T12:00:00Z",
  family: 9,
  inflight_token: "tok",
  message_id: 10,
  realm: "r",
  resource: "q",
  session_id: "s",
};

export const queueInflightModel = {
  area: "a",
  attempts: 8,
  expiresAt: "2026-05-04T12:00:00Z",
  family: 9,
  inflightToken: "tok",
  messageId: 10,
  realm: "r",
  resource: "q",
  sessionId: "s",
};

export const kvStatsDto: Parameters<typeof mapKvStats>[0] = {
  commits_failed_total: 9,
  diagnostics: healthyDiagnostics,
  invalid_transaction_rejects_total: 11,
  operations_per_second: 1.5,
  transactions_active: 2,
};

export const kvStatsModel = {
  commitsFailedTotal: 9,
  invalidTransactionRejectsTotal: 11,
  operationsPerSecond: 1.5,
  transactionsActive: 2,
};

export const leaseStatsDto: Parameters<typeof mapLeaseStats>[0] = {
  acquire_timeouts_total: 4,
  diagnostics: healthyDiagnostics,
  failure_total: 6,
  forced_releases_total: 5,
  leases_active: 3,
  invalid_token_rejects_total: 7,
  oldest_lease_age_seconds: 8,
  ownership_churn_total: 11,
  operations_per_second: 2.5,
  requests_total: 8,
  success_total: 9,
  waiter_depth: 10,
};

export const leaseStatsModel = {
  acquireTimeoutsTotal: 4,
  forcedReleasesTotal: 5,
  invalidTokenRejectsTotal: 7,
  leasesActive: 3,
  oldestLeaseAgeSeconds: 8,
  operationsPerSecond: 2.5,
  waiterDepth: 10,
};

export const noticeStatsDto: Parameters<typeof mapNoticeStats>[0] = {
  delivery_drops_total: 4,
  diagnostics: healthyDiagnostics,
  failure_total: 6,
  publishes_per_second: 1.25,
  routes_active: 2,
  max_route_subscribers: 5,
  requests_total: 7,
  success_total: 8,
  subscriptions_active: 9,
  unsubscribes_total: 10,
  wildcard_limit_rejects_total: 10,
};

export const noticeStatsModel = {
  publishesPerSecond: 1.25,
  deliveryDropsTotal: 4,
  routesActive: 2,
  wildcardLimitRejectsTotal: 10,
  subscriptionsActive: 9,
  maxRouteSubscribers: 5,
};

export const rpcStatsDto: Parameters<typeof mapRpcStats>[0] = {
  acks_rejected_wrong_worker_total: 14,
  backpressure_rejects_total: 8,
  duplicate_correlation_rejects_total: 9,
  diagnostics: healthyDiagnostics,
  failure_total: 6,
  invalid_sequence_errors_dropped_total: 18,
  invalid_sequence_errors_forwarded_total: 17,
  invalid_sequence_responses_total: 16,
  operations_per_second: 5.5,
  oldest_pending_request_age_seconds: 11,
  pending_routes_active: 12,
  slowest_worker_average_latency_ms: 4.5,
  request_timeouts_total: 7,
  requests_pending: 6,
  requests_total: 10,
  responses_dropped_closed_caller_total: 11,
  responses_missing_pending_total: 12,
  worker_latency_buckets: {
    under_5ms: 1,
    under_25ms: 0,
    under_100ms: 0,
    over_100ms: 0,
  },
  success_total: 13,
  wrong_worker_rejects_total: 15,
  workers_registered: 7,
};

export const rpcStatsModel = {
  invalidSequenceErrorsDroppedTotal: 18,
  invalidSequenceErrorsForwardedTotal: 17,
  invalidSequenceResponsesTotal: 16,
  failureTotal: 6,
  operationsPerSecond: 5.5,
  pendingRoutesActive: 12,
  requestsPending: 6,
  responsesDroppedClosedCallerTotal: 11,
  responsesMissingPendingTotal: 12,
  requestTimeoutsTotal: 7,
  workersRegistered: 7,
};

export const scheduleStatsDto: Parameters<typeof mapScheduleStats>[0] = {
  ack_failures_total: 1,
  cancel_persistence_failures_total: 9,
  create_persistence_failures_total: 7,
  diagnostics: healthyDiagnostics,
  executions_per_minute: 2.5,
  oldest_pending_claim_age_seconds: 0,
  request_latency_buckets: {
    under_1ms: 8,
    under_5ms: 9,
    under_10ms: 10,
    under_50ms: 11,
    under_100ms: 12,
    under_500ms: 13,
    under_1s: 14,
    under_5s: 15,
    over_5s: 16,
  },
  notify_failures_total: 3,
  pending_ack_retries: 0,
  overdue_normalizations_total: 4,
  pending_fire_claims: 5,
  schedules_active: 6,
  subscriptions_active: 7,
  upsert_persistence_failures_total: 8,
};

export const scheduleStatsModel = {
  ackFailuresTotal: 1,
  cancelPersistenceFailuresTotal: 9,
  createPersistenceFailuresTotal: 7,
  executionsPerMinute: 2.5,
  notifyFailuresTotal: 3,
  overdueNormalizationsTotal: 4,
  pendingFireClaims: 5,
  schedulesActive: 6,
  subscriptionsActive: 7,
  upsertPersistenceFailuresTotal: 8,
};

export const streamStatsDto: Parameters<typeof mapStreamStats>[0] = {
  diagnostics: healthyDiagnostics,
  append_sessions_active: 0,
  append_sessions_ended_total: 0,
  append_sessions_started_total: 0,
  append_conflicts_total: 15,
  failure_total: 16,
  events_total: 11,
  operations_per_second: 12.5,
  notify_drops_total: 17,
  request_latency_buckets: {
    under_1ms: 22,
    under_5ms: 23,
    under_10ms: 24,
    under_50ms: 25,
    under_100ms: 26,
    under_500ms: 27,
    under_1s: 28,
    under_5s: 29,
    over_5s: 30,
  },
  watermark_lag_buckets: {
    caught_up: 18,
    over_100: 21,
    under_10: 19,
    under_100: 20,
  },
  requests_total: 18,
  success_total: 19,
  streams_active: 13,
  subscriptions_active: 14,
};

export const streamStatsModel = {
  eventsTotal: 11,
  operationsPerSecond: 12.5,
  watermarkLagBuckets: {
    caughtUp: 18,
    over100: 21,
    under10: 19,
    under100: 20,
  },
  streamsActive: 13,
  subscriptionsActive: 14,
};
