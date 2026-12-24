import { watch } from "@askrjs/askr/resources";
import { RefreshCwIcon } from "@askrjs/lucide";
import { Badge, Block, Button, PageHeader, Text } from "@askrjs/themes/components";
import { setPageTitle } from "./domain-page-frame";
import { hasText } from "@/shared/present";

export interface DomainHeaderProps {
  readonly compact?: boolean;
  readonly description?: string;
  readonly eyebrow?: string;
  readonly domain?: string;
  readonly primaryAction?: {
    readonly busy?: boolean;
    readonly disabled?: boolean;
    readonly icon?: unknown;
    readonly label: string;
    readonly onPress: () => void;
  };
  readonly secondaryAction?: {
    readonly busy?: boolean;
    readonly disabled?: boolean;
    readonly icon?: unknown;
    readonly label: string;
    readonly onPress: () => void;
  };
  readonly freshness?: {
    readonly label: string;
    readonly tone?: "default" | "info" | "success" | "warning" | "danger";
  };
  readonly status?: {
    readonly detail?: string;
    readonly freshness?: {
      readonly label: string;
      readonly tone?: "default" | "info" | "success" | "warning" | "danger";
    };
    readonly label?: string;
    readonly tone?: "default" | "info" | "success" | "warning" | "danger";
  };
  readonly title: string;
  readonly onRefresh?: () => void;
}

export default function DomainHeader({
  eyebrow,
  compact = false,
  description,
  domain: _domain,
  freshness,
  primaryAction,
  secondaryAction,
  status,
  title,
  onRefresh,
}: DomainHeaderProps) {
  watch(() => title, setPageTitle);

  const action =
    primaryAction ??
    (onRefresh
      ? {
          label: "Refresh",
          onPress: onRefresh,
        }
      : null);

  return (
    <header class="domain-header">
      <Text as="span" class="domain-header-kicker">
        {eyebrow ?? _domain ?? "Broker workspace"}
      </Text>
      <PageHeader
        class="domain-header-page"
        title={
          <span class="domain-header-title-row">
            <span>{title}</span>
            {hasText(status?.label) ? (
              <Badge role="status" aria-live="polite" variant={status.tone ?? "info"}>
                {status.label}
              </Badge>
            ) : null}
            {freshness || status?.freshness ? (
              <Badge
                role="status"
                aria-live="polite"
                variant={(freshness ?? status?.freshness)?.tone ?? "info"}
              >
                {(freshness ?? status?.freshness)?.label}
              </Badge>
            ) : null}
          </span>
        }
        actions={
          action || secondaryAction ? (
            <Block direction="row" gap="xs" wrap={true}>
              {secondaryAction ? (
                <Button
                  variant="outline"
                  aria-label={secondaryAction.label}
                  aria-busy={secondaryAction.busy === true ? "true" : undefined}
                  disabled={secondaryAction.disabled === true || secondaryAction.busy === true}
                  title={secondaryAction.label}
                  onPress={secondaryAction.onPress}
                >
                  {secondaryAction.icon ?? <RefreshCwIcon size={16} />}
                  <span>{secondaryAction.label}</span>
                </Button>
              ) : null}
              {action ? (
                <Button
                  variant={secondaryAction ? undefined : "outline"}
                  aria-label={action.label}
                  aria-busy={action.busy === true ? "true" : undefined}
                  disabled={action.disabled === true || action.busy === true}
                  title={action.label}
                  onPress={action.onPress}
                >
                  {action.icon ??
                    (action.label.startsWith("Refresh") ? <RefreshCwIcon size={16} /> : null)}
                  <span>{action.label}</span>
                </Button>
              ) : null}
            </Block>
          ) : undefined
        }
      />
      {!compact && hasText(description) ? (
        <Text as="p" class="domain-header-description" tone="muted">
          {description}
        </Text>
      ) : null}
      {!compact && hasText(status?.detail) ? (
        <Text as="p" class="domain-header-detail" tone="muted">
          {status.detail}
        </Text>
      ) : null}
    </header>
  );
}
