import type { Unanswered } from "@/shared/unanswered";

export interface QueueResourceRef {
  readonly realm: string;
  readonly area: string;
  readonly resource: string;
}

export type QueueStatus = "idle" | "draining" | "backlogged" | "falling_behind";

export interface QueueOperationalSummary {
  readonly completeSuccessTotal: number;
  readonly enqueueSuccessTotal: number;
  readonly inRatePerSecond: number;
  readonly messagesDeadLettered: number;
  readonly messagesDelayed: number;
  readonly messagesInflight: number;
  readonly messagesReady: number;
  readonly messagesTotal: number;
  readonly oldestBacklogAgeSeconds: number;
  readonly outRatePerSecond: number;
  readonly status: QueueStatus;
  readonly subscriptionsActive: number;
}

export interface QueueRealmSummary extends QueueOperationalSummary {
  readonly areaCount: number;
  readonly queueCount: number;
  readonly realm: string;
}

export interface QueueAreaSummary extends QueueOperationalSummary {
  readonly area: string;
  readonly queueCount: number;
  readonly realm: string;
}

export interface QueueResourceSummary extends QueueOperationalSummary {
  readonly area: string;
  readonly familyCount: number;
  readonly realm: string;
  readonly resource: string;
}

export interface QueueStatsSummary {
  readonly inflightActive: number;
  readonly messagesDeadLettered: number;
  readonly messagesDelayed: number;
  readonly messagesPending: number;
  readonly messagesReady: number;
  readonly oldestBacklogAgeSeconds: number;
  readonly operationsPerSecond: number;
}

export interface QueueOverview {
  readonly realms: readonly QueueRealmSummary[];
  readonly stats: QueueStatsSummary;
}

export interface QueueRealmDetail extends QueueOperationalSummary {
  readonly areaCount: number;
  readonly areas: readonly QueueAreaSummary[];
  readonly queueCount: number;
  readonly queues: readonly QueueResourceSummary[];
  readonly realm: string;
}

export interface QueueAreaDetail extends QueueOperationalSummary {
  readonly area: string;
  readonly queueCount: number;
  readonly queues: readonly QueueResourceSummary[];
  readonly realm: string;
}

export interface DeadLetterFilters {
  readonly family?: number;
}

export interface DeadLetterList {
  readonly unanswered?: Unanswered;
  readonly messages: readonly DeadLetterMessage[];
  /** The queue counts more dead letters than are listed. */
  readonly truncated: boolean;
}

export interface DeadLetterMessage {
  readonly realm: string;
  readonly area: string;
  readonly resource: string;
  readonly family: number;
  readonly messageId: number;
  readonly attempts: number;
  readonly reason: string;
  readonly deadLetteredAt: string;
}

export interface QueueInventoryArea {
  readonly area: string;
  readonly resourceEntries: readonly QueueResourceSummary[];
  readonly resources: readonly string[];
}

export interface QueueInventoryRealm {
  readonly areas: readonly QueueInventoryArea[];
  readonly realm: string;
}

export interface QueueInventory {
  readonly unanswered?: Unanswered;
  readonly domain: "queue";
  readonly nextAfter?: string;
  readonly refusedCursor?: string;
  readonly realms: readonly QueueInventoryRealm[];
}
