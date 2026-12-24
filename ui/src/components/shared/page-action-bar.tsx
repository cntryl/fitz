import { Link } from "@askrjs/askr/router";
import { For, Show } from "@askrjs/askr/control";
import { Button } from "@askrjs/themes/components";
import { hasText } from "@/shared/present";

export interface PageActionItem {
  readonly href?: string;
  readonly label: string;
  readonly onPress?: () => void;
  readonly variant?: "primary" | "outline" | "ghost";
}

export interface PageActionBarProps {
  readonly actions: readonly PageActionItem[];
  readonly description?: string;
  readonly label?: string;
}

export default function PageActionBar({
  actions,
  description,
  label = "Page actions",
}: PageActionBarProps) {
  return (
    <Show when={actions.length > 0 || Boolean(description)}>
      <section class="page-action-bar" aria-label={label}>
        {hasText(description) ? <p>{description}</p> : null}
        <Show when={actions.length > 0}>
          <div class="page-action-bar-actions">
            <For each={actions} by={(action) => `${action.label}:${action.href ?? "button"}`}>
              {(action) =>
                hasText(action.href) ? (
                  <Link class="page-action-link" href={action.href}>
                    {action.label}
                  </Link>
                ) : (
                  <Button
                    type="button"
                    variant={action.variant ?? "outline"}
                    onPress={action.onPress ?? (() => {})}
                  >
                    {action.label}
                  </Button>
                )
              }
            </For>
          </div>
        </Show>
      </section>
    </Show>
  );
}
