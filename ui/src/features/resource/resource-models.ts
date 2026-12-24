import type { GenericResourceDomainSegment } from "@/shared/navigation/domains";
import type { Unanswered } from "@/shared/unanswered";

export type DomainId = GenericResourceDomainSegment;

export interface ResourceInventoryResource {
  readonly activeLeases?: number;
  readonly committedEventCount?: number;
  readonly estimateComplete?: boolean;
  readonly estimatedRecordCount?: number;
  readonly estimatedStorageBytes?: number;
  readonly operation?: string;
  readonly readLatencyAvgMs?: number;
  readonly readLatencyP95Ms?: number;
  readonly resource: string;
  readonly transactionsActive?: number;
  readonly writeLatencyAvgMs?: number;
  readonly writeLatencyP95Ms?: number;
  readonly messagesDeadLettered?: number;
  readonly messagesDelayed?: number;
  readonly messagesInflight?: number;
  readonly messagesReady?: number;
  readonly nextRun?: string | null;
  readonly notificationsReceived?: number;
  readonly oldestBacklogAgeSeconds?: number;
  readonly oldestLeaseAgeSeconds?: number;
  readonly pendingClaims?: number;
  readonly publishesPerMinute?: number;
  readonly requestsPending?: number;
  readonly schedulesActive?: number;
  readonly sessionsActive?: number;
  readonly sizeBytes?: number;
  readonly slowestWorkerAverageLatencyMs?: number | null;
  readonly subscriptionsActive?: number;
  readonly waiters?: number;
  readonly workersRegistered?: number;
}

export interface ResourceInventoryArea {
  readonly area: string;
  readonly resources: readonly string[];
  readonly resourceEntries: readonly ResourceInventoryResource[];
}

export interface ResourceInventoryRealm {
  readonly areas: readonly ResourceInventoryArea[];
  readonly realm: string;
}

export interface ResourceInventory {
  readonly unanswered?: Unanswered;
  readonly nextAfter?: string;
  readonly refusedCursor?: string;
  readonly domain: DomainId;
  readonly realms: readonly ResourceInventoryRealm[];
}
