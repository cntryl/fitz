import {
  AlertDialog,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogOverlay,
  AlertDialogPortal,
  AlertDialogTitle,
} from "@askrjs/ui";
import { Alert, Button, Block } from "@askrjs/themes/components";
import type { DeadLetterAction } from "./queue-actions";
import { formatUnknownError } from "@/shared/errors/format";
import { isPresent } from "@/shared/present";

export interface QueueDeadLetterDialogProps {
  readonly actionError?: unknown;
  readonly actionPending: boolean;
  readonly confirmation: DeadLetterAction | null;
  readonly onOpenChange: (open: boolean) => void;
  readonly onRunAction: () => void;
  readonly scopeLabel: string;
}

export function deadLetterDialogCopy(
  kind: DeadLetterAction["kind"],
  messageId: number,
  scopeLabel: string,
) {
  return kind === "replay"
    ? {
        confirmLabel: "Replay message",
        pendingLabel: "Replaying...",
        title: "Replay dead-letter message?",
        description: `Replay message ${messageId} in ${scopeLabel}.`,
      }
    : {
        confirmLabel: "Purge message",
        pendingLabel: "Purging...",
        title: "Purge dead-letter message?",
        description: `Purge message ${messageId} from ${scopeLabel}. This is permanent.`,
      };
}

export default function QueueDeadLetterDialog({
  actionError,
  actionPending,
  confirmation,
  onOpenChange,
  onRunAction,
  scopeLabel,
}: QueueDeadLetterDialogProps) {
  const copy = confirmation
    ? deadLetterDialogCopy(confirmation.kind, confirmation.message.messageId, scopeLabel)
    : null;

  return (
    <AlertDialog open={isPresent(confirmation)} onOpenChange={onOpenChange}>
      <AlertDialogPortal>
        <AlertDialogOverlay />
        {confirmation && copy ? (
          <AlertDialogContent role="alertdialog">
            <AlertDialogTitle>{copy.title}</AlertDialogTitle>

            <AlertDialogDescription>{copy.description}</AlertDialogDescription>

            {isPresent(actionError) ? (
              <Alert
                variant="danger"
                title={`${confirmation.kind === "replay" ? "Replay" : "Purge"} failed`}
                description={formatUnknownError(actionError)}
              />
            ) : null}

            <Block direction="row" gap="xs" justify="end" wrap={true}>
              <AlertDialogCancel asChild>
                <Button variant="secondary" type="button" disabled={actionPending}>
                  Cancel
                </Button>
              </AlertDialogCancel>

              <Button
                variant={confirmation.kind === "purge" ? "destructive" : undefined}
                type="button"
                onPress={onRunAction}
                disabled={actionPending}
                aria-busy={actionPending}
              >
                {actionPending ? copy.pendingLabel : copy.confirmLabel}
              </Button>
            </Block>
          </AlertDialogContent>
        ) : null}
      </AlertDialogPortal>
    </AlertDialog>
  );
}
