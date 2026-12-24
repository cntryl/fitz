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
import type { DeepReadonly } from "@/shared/types";
import { renderUnansweredNote, unsaidUnanswered } from "@/components/shared/unanswered-note";
import type { Unanswered } from "@/shared/unanswered";

export interface QueueResourceMessagesProps {
  readonly resourceRef: QueueResourceRef;
  readonly scopeLabel: string;
  /** What the note of the page already says about families that did not answer. */
  readonly said?: Unanswered;
}

function renderDeadLetterSection(
  query: DeepReadonly<ReturnType<typeof createQueueDeadLettersQuery>>,
  pending: DeepReadonly<DeadLetterAction> | null,
  choose: (action: DeadLetterAction) => void,
) {
  return (
    <Block id="queue-dead-letters-state" direction="column" gap="sm">
      <Show when={query.refreshing && query.data}>
        <QueryRefreshingState description="Refreshing queue dead letters..." />
      </Show>
      <Show when={query.loading}>
        <QueryLoadingState description="Loading queue dead letters..." />
      </Show>
      <Show when={query.error}>
        <QueryErrorState
          title="Unable to load dead letters"
          error={query.error}
          onRetry={() => void query.refresh()}
        />
      </Show>
      <Show when={query.data}>
        {(list) => (
          <QueueResourceDeadLettersPanel
            messages={list.messages}
            truncated={list.truncated}
            onReload={() => void query.refresh()}
            reloading={query.refreshing}
            onReplay={(message) => {
              choose({ kind: "replay", message });
            }}
            onPurge={(message) => {
              choose({ kind: "purge", message });
            }}
            pendingAction={pending?.kind ?? null}
            pendingMessageId={pending?.message.messageId ?? null}
          />
        )}
      </Show>
    </Block>
  );
}

function renderInflightSection(
  query: DeepReadonly<ReturnType<typeof createQueueResourceInflightQuery>>,
) {
  return (
    <Block id="queue-inflight-state" direction="column" gap="sm">
      <Show when={query.refreshing && query.data}>
        <QueryRefreshingState description="Refreshing queue inflight entries..." />
      </Show>
      <Show when={query.loading}>
        <QueryLoadingState description="Loading queue inflight entries..." />
      </Show>
      <Show when={query.error}>
        <QueryErrorState
          title="Unable to load inflight entries"
          error={query.error}
          onRetry={() => void query.refresh()}
        />
      </Show>
      <Show when={query.data}>
        {(list) => <QueueResourceInflightPanel messages={list.messages} />}
      </Show>
    </Block>
  );
}

/**
 * Dead-letter and inflight message lists. These are data rows, so the page renders
 * this component only after the operator asks; creating it is what starts the reads.
 */
export default function QueueResourceMessages({
  resourceRef,
  scopeLabel,
  said,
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

      {renderUnansweredNote(
        unsaidUnanswered(deadLettersQuery.data?.unanswered, said),
        unsaidUnanswered(inflightQuery.data?.unanswered, said),
      )}

      {renderDeadLetterSection(deadLettersQuery, pending, (next) => {
        confirmation.set(next);
      })}

      {renderInflightSection(inflightQuery)}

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
