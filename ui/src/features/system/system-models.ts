import type { GlobalTroubleshootingDiagnostics } from "@/adapters";
import type { DeepReadonly } from "@/shared/types";
import type { Unanswered } from "@/shared/unanswered";

export interface BrokerStatsSummary {
  readonly connections: number;
  readonly messagesPerSecond: number;
  readonly realms: readonly string[];
  readonly sessions: number;
  readonly uptimeSeconds: number;
}

export interface SystemDomainStatsSummary {
  readonly kv: {
    readonly commitsFailedTotal: number;
    readonly invalidTransactionRejectsTotal: number;
    readonly operationsPerSecond: number;
    readonly transactionsActive: number;
  };
  readonly lease: {
    readonly acquireTimeoutsTotal: number;
    readonly failureTotal: number;
    readonly forcedReleasesTotal: number;
    readonly invalidTokenRejectsTotal: number;
    readonly leasesActive: number;
    readonly oldestLeaseAgeSeconds: number;
    readonly operationsPerSecond: number;
    readonly requestsTotal: number;
    readonly successTotal: number;
    readonly waiterDepth: number;
  };
  readonly notice: {
    readonly deliveryDropsTotal: number;
    readonly failureTotal: number;
    readonly publishesPerSecond: number;
    readonly requestsTotal: number;
    readonly successTotal: number;
    readonly subscriptionsActive: number;
    readonly unsubscribesTotal: number;
    readonly wildcardLimitRejectsTotal: number;
  };
  readonly queue: {
    readonly inflightActive: number;
    readonly messagesDeadLettered: number;
    readonly messagesDelayed: number;
    readonly messagesPending: number;
    readonly messagesReady: number;
    readonly operationsPerSecond: number;
  };
  readonly rpc: {
    readonly backpressureRejectsTotal: number;
    readonly duplicateCorrelationRejectsTotal: number;
    readonly failureTotal: number;
    readonly invalidSequenceErrorsDroppedTotal: number;
    readonly invalidSequenceErrorsForwardedTotal: number;
    readonly invalidSequenceResponsesTotal: number;
    readonly operationsPerSecond: number;
    readonly pendingRoutesActive: number;
    readonly requestTimeoutsTotal: number;
    readonly requestsPending: number;
    readonly requestsTotal: number;
    readonly responsesDroppedClosedCallerTotal: number;
    readonly responsesMissingPendingTotal: number;
    readonly successTotal: number;
    readonly wrongWorkerRejectsTotal: number;
    readonly workersRegistered: number;
  };
  readonly schedule: {
    readonly ackFailuresTotal: number;
    readonly cancelPersistenceFailuresTotal: number;
    readonly createPersistenceFailuresTotal: number;
    readonly executionsPerMinute: number;
    readonly notifyFailuresTotal: number;
    readonly overdueNormalizationsTotal: number;
    readonly pendingFireClaims: number;
    readonly schedulesActive: number;
    readonly subscriptionsActive: number;
    readonly upsertPersistenceFailuresTotal: number;
  };
  readonly stream: {
    readonly appendConflictsTotal: number;
    readonly failureTotal: number;
    readonly eventsTotal: number;
    readonly notifyDropsTotal: number;
    readonly operationsPerSecond: number;
    readonly requestsTotal: number;
    readonly successTotal: number;
    readonly streamsActive: number;
    readonly subscriptionsActive: number;
  };
}

export interface MetricsPreview {
  readonly raw: string;
  readonly lines: readonly string[];
  readonly lineCount: number;
}

export interface SystemOverview {
  readonly unanswered?: Unanswered;
  readonly broker: BrokerStatsSummary;
  readonly diagnostics: DeepReadonly<GlobalTroubleshootingDiagnostics>;
  readonly domains: SystemDomainStatsSummary;
  readonly fetchedAt: string;
  readonly metrics: MetricsPreview;
  /** JSON pointers to stats that were not measured; their zeros mean unknown. */
  readonly unavailableFields?: readonly string[];
}
