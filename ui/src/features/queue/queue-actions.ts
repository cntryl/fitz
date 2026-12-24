import { createMutation } from "@askrjs/askr/data";
import { queueService } from "./queue-service";
import type { DeadLetterMessage, QueueResourceRef } from "./queue-models";
import {
  queueAreaQueryKey,
  queueDeadLettersQueryPrefix,
  queueOverviewQueryKey,
  queueInventoryQueryKey,
  queueRealmQueryKey,
} from "./queue-query";
import { queueResourceQueryKey } from "./queue-resource-query";

export interface DeadLetterAction {
  readonly kind: "replay" | "purge";
  readonly message: DeadLetterMessage;
}

export function affectedQueueKeys(resourceRef: QueueResourceRef, family: string) {
  return [
    queueOverviewQueryKey(family),
    queueInventoryQueryKey(family),
    queueRealmQueryKey(resourceRef.realm, family),
    queueAreaQueryKey(resourceRef.realm, resourceRef.area, family),
    // The resource prefix includes inflight and timeline reads.
    queueResourceQueryKey(resourceRef, family),
    queueDeadLettersQueryPrefix(resourceRef, family),
  ];
}

export function createDeadLetterMutation(resourceRef: QueueResourceRef) {
  return createMutation<DeadLetterAction, boolean>({
    action: ({ kind, message }, { signal }) => {
      const run = kind === "replay" ? queueService.replayDeadLetter : queueService.purgeDeadLetter;
      return run(resourceRef, message.messageId, message.family, { signal });
    },
    affects: ({ message }) => affectedQueueKeys(resourceRef, String(message.family)),
    afterSuccess: "invalidate",
  });
}
