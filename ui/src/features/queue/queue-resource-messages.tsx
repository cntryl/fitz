import { state } from "@askrjs/askr";
import { Show } from "@askrjs/askr/control";
import { RefreshCwIcon } from "@askrjs/lucide";
import { Block, Button } from "@askrjs/themes/components";
import {
  QueryErrorState,
  QueryLoadingState,
  QueryRefreshingState,
} from "@/components/shared/query-state";
import { createDeadLetterMutation, type DeadLetterAction } from "./queue-actions";
import QueueDeadLetterDialog from "@/features/queue/queue-dead-letter-dialog";
import { createQueueDeadLettersQuery } from "@/features/queue/queue-query";
import type { QueueResourceRef } from "@/features/queue/queue-resource-models";
import {
  QueueResourceDeadLettersPanel,
  QueueResourceInflightPanel,
} from "@/features/queue/queue-resource-panels";
import { createQueueResourceInflightQuery } from "@/features/queue/queue-resource-query";

export interface QueueResourceMessagesProps {
  resourceRef: QueueResourceRef;
  scopeLabel: string;
}

/**
 * Dead-letter and inflight message lists. These are data rows, so the page renders
 * this component only after the operator asks; creating it is what starts the reads.
 */
export default function QueueResourceMessages({
  resourceRef,
  scopeLabel,
}: QueueResourceMessagesProps) {
  const inflightQuery = createQueueResourceInflightQuery(resourceRef);
  const deadLettersQuery = createQueueDeadLettersQuery(resourceRef);
  const action = createDeadLetterMutation(resourceRef);
  const confirmation = state<DeadLetterAction | null>(null);
  const pending = action.pending ? confirmation() : null;
  const refreshing = inflightQuery.refreshing || deadLettersQuery.refreshing;

  async function runDeadLetterAction() {
    const request = confirmation();
    if (!request || action.pending) return;
    try {
      await action.execute(request);
      confirmation.set(null);
    } catch {
      // Keep the failed action available for retry in the dialog.
    }
  }

  return (
    <Block direction="column" gap="sm">
      <Block direction="row" justify="end">
        <Button
          variant="outline"
          aria-busy={refreshing ? "true" : undefined}
          disabled={refreshing}
          onPress={() =>
            void Promise.allSettled([inflightQuery.refresh(), deadLettersQuery.refresh()])
          }
        >
          <RefreshCwIcon size={16} />
          Refresh messages
        </Button>
      </Block>

      <Block id="queue-dead-letters-state" direction="column" gap="sm">
        <Show when={deadLettersQuery.refreshing && deadLettersQuery.data}>
          <QueryRefreshingState description="Refreshing queue dead letters..." />
        </Show>
        <Show when={deadLettersQuery.loading && !deadLettersQuery.data}>
          <QueryLoadingState description="Loading queue dead letters..." />
        </Show>
        <Show when={deadLettersQuery.error}>
          <QueryErrorState
            title="Unable to load dead letters"
            error={deadLettersQuery.error}
            onRetry={() => void deadLettersQuery.refresh()}
          />
        </Show>
        <Show when={deadLettersQuery.data}>
          {(list) => (
            <QueueResourceDeadLettersPanel
              messages={list.messages}
              truncated={list.truncated}
              onReload={() => void deadLettersQuery.refresh()}
              reloading={deadLettersQuery.refreshing}
              onReplay={(message) => {
                confirmation.set({ kind: "replay", message });
              }}
              onPurge={(message) => {
                confirmation.set({ kind: "purge", message });
              }}
              pendingAction={pending?.kind ?? null}
              pendingMessageId={pending?.message.messageId ?? null}
            />
          )}
        </Show>
      </Block>

      <Block id="queue-inflight-state" direction="column" gap="sm">
        <Show when={inflightQuery.refreshing && inflightQuery.data}>
          <QueryRefreshingState description="Refreshing queue inflight entries..." />
        </Show>
        <Show when={inflightQuery.loading && !inflightQuery.data}>
          <QueryLoadingState description="Loading queue inflight entries..." />
        </Show>
        <Show when={inflightQuery.error}>
          <QueryErrorState
            title="Unable to load inflight entries"
            error={inflightQuery.error}
            onRetry={() => void inflightQuery.refresh()}
          />
        </Show>
        <Show when={inflightQuery.data}>
          {(messages) => <QueueResourceInflightPanel messages={messages} />}
        </Show>
      </Block>

      <QueueDeadLetterDialog
        actionError={action.error}
        actionPending={action.pending}
        confirmation={confirmation()}
        onOpenChange={(open) => {
          if (!open && !action.pending) {
            action.reset();
            confirmation.set(null);
          }
        }}
        onRunAction={() => void runDeadLetterAction()}
        scopeLabel={scopeLabel}
      />
    </Block>
  );
}
