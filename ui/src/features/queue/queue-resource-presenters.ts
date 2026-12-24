import type {
  QueueResourceDetail,
  QueueResourceRef,
  QueueResourceTimelineEvent,
} from "@/features/queue/queue-resource-models";
import { formatDurationSeconds } from "@/shared/format";
import { hasText, isPresent } from "@/shared/present";

export type QueueStateTone = "info" | "success" | "warning" | "danger";

/**
 * Shared with the queue inventory tier so the same backlog age never reads as
 * "3d" in the resource table and "72h" on the resource page.
 */
export function humanizeSeconds(seconds: number) {
  return formatDurationSeconds(seconds);
}

export function formatRate(value: number) {
  return value.toFixed(2);
}

const STATUS_LABELS: Record<QueueResourceDetail["status"], string> = {
  falling_behind: "Falling behind",
  backlogged: "Backlogged",
  draining: "Draining",
  idle: "Idle",
};

export function formatStatus(status: QueueResourceDetail["status"]) {
  return STATUS_LABELS[status];
}

export function formatTimelineKind(kind: string) {
  switch (kind) {
    case "failure":
      return "Failure";
    case "retry":
      return "Retry";
    case "ownership_change":
      return "Ownership change";
    case "state_flip":
      return "State flip";
    case "registration":
      return "Registration";
    case "transition":
      return "Transition";
    default:
      return "Observation";
  }
}

export function formatQueueScope(
  scope: Pick<QueueResourceRef, "area" | "realm" | "resource"> & {
    readonly family?: number | null;
  },
) {
  const base = `${scope.realm} / ${scope.area} / ${scope.resource}`;
  return isPresent(scope.family) ? `${base} / family ${scope.family}` : base;
}

export function describeQueueState(detail: QueueResourceDetail): {
  label: string;
  tone: QueueStateTone;
} {
  if (detail.messagesDeadLettered > 0) {
    return {
      label: "Dead letters",
      tone: "warning",
    };
  }

  if (detail.messagesReady > 0) {
    return {
      label: "Ready work",
      tone: "info",
    };
  }

  if (detail.messagesDelayed > 0) {
    return {
      label: "Scheduled messages",
      tone: "info",
    };
  }

  if (detail.messagesInflight > 0) return { label: "Reservations active", tone: "info" };
  return { label: "No queued work", tone: "info" };
}

export function formatTimelineContext(event: QueueResourceTimelineEvent) {
  return [
    `Scope: ${event.realm} / ${event.area} / ${event.resource}`,
    hasText(event.operation) ? `Operation: ${event.operation}` : null,
    isPresent(event.messageId) ? `Message: ${event.messageId}` : null,
    isPresent(event.attempts) ? `Attempts: ${event.attempts}` : null,
    hasText(event.ownerSession) ? `Owner session: ${event.ownerSession}` : null,
    hasText(event.workerSession) ? `Worker session: ${event.workerSession}` : null,
    hasText(event.correlationId) ? `Correlation: ${event.correlationId}` : null,
  ].filter((value): value is string => value !== null);
}
