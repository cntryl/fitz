import type { QueueResourceRef, QueueStatus } from "./queue-models";
import type { Unanswered } from "@/shared/unanswered";

export interface QueueResourceComparisonScope {
  readonly area: string;
  readonly family?: number | null;
  readonly realm: string;
  readonly resource: string;
}

export interface QueueResourceComparisonMetrics {
  readonly ageSeconds?: number | null;
  readonly backlog?: number | null;
  readonly deadLetters?: number | null;
  readonly delayed?: number | null;
  readonly inflight?: number | null;
  readonly ready?: number | null;
  readonly recentTransitionCount?: number | null;
  readonly waiters?: number | null;
}

export interface QueueResourceComparisonSide {
  readonly metrics: QueueResourceComparisonMetrics;
  readonly scope: QueueResourceComparisonScope;
}

export interface QueueResourceComparison {
  readonly comparisonMode: string;
  readonly derived: boolean;
  readonly delta: QueueResourceComparisonMetrics;
  readonly left: QueueResourceComparisonSide;
  readonly right: QueueResourceComparisonSide;
  readonly summary: string;
}

export type QueueResourceTimelineKind =
  | "observation"
  | "transition"
  | "failure"
  | "retry"
  | "ownership_change"
  | "state_flip"
  | "registration";

export interface QueueResourceTimelineEvent {
  readonly ageSeconds?: number | null;
  readonly area: string;
  readonly attempts?: number | null;
  readonly correlationId?: string | null;
  readonly kind: QueueResourceTimelineKind;
  readonly messageId?: number | null;
  readonly observedAt: string;
  readonly operation?: string | null;
  readonly ownerSession?: string | null;
  readonly realm: string;
  readonly resource: string;
  readonly summary: string;
  readonly workerSession?: string | null;
}

export interface QueueResourceTimeline {
  readonly unanswered?: Unanswered;
  readonly area: string;
  readonly derived: boolean;
  readonly events: readonly QueueResourceTimelineEvent[];
  readonly limit: number;
  readonly realm: string;
  readonly resource: string;
}

export interface QueueResourceDetail {
  readonly unanswered?: Unanswered;
  readonly area: string;
  readonly realm: string;
  readonly resource: string;
  readonly completeSuccessTotal: number;
  readonly enqueueSuccessTotal: number;
  readonly inRatePerSecond: number;
  readonly messagesReady: number;
  readonly messagesInflight: number;
  readonly messagesDelayed: number;
  readonly messagesDeadLettered: number;
  readonly messagesTotal: number;
  readonly oldestBacklogAgeSeconds: number;
  readonly oldestMessageAgeSeconds: number;
  readonly outRatePerSecond: number;
  readonly status: QueueStatus;
  readonly subscriptionsActive: number;
}

export interface QueueInflightMessage {
  readonly area: string;
  readonly attempts: number;
  readonly expiresAt: string;
  readonly family: number;
  readonly inflightToken: string;
  readonly messageId: number;
  readonly realm: string;
  readonly resource: string;
  readonly sessionId: string;
}

export interface QueueInflightList {
  readonly messages: readonly QueueInflightMessage[];
  readonly unanswered?: Unanswered;
}

export type { QueueResourceRef };
