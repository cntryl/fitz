import { For } from "@askrjs/askr/control";
import {
  Block,
  Card,
  CardContent,
  Section,
  Stat,
  StatDescription,
  StatLabel,
  StatValue,
  Text,
} from "@askrjs/themes/components";
import { formatDisplayValue } from "@/shared/format";
import { hasText } from "@/shared/present";

export interface DomainSummaryItem {
  readonly caption?: string;
  readonly label: string;
  readonly value: string | number;
}

export interface DomainSummaryStripProps {
  readonly ariaLabel?: string;
  readonly class?: string;
  readonly description?: string;
  readonly id?: string;
  readonly items: readonly DomainSummaryItem[];
  readonly title?: string;
}

export default function DomainSummaryStrip({
  ariaLabel,
  class: className,
  description,
  id,
  items,
  title,
}: DomainSummaryStripProps) {
  // oxlint-disable-next-line unicorn/prefer-string-replace-all -- replaceAll needs lib ES2021.
  const slug = title?.toLowerCase().replace(/[^a-z0-9]+/gu, "-");
  const titleId = hasText(title) ? (id ?? `${slug}-title`) : undefined;

  return (
    <Section
      class={`domain-summary-strip${hasText(className) ? ` ${className}` : ""}`}
      direction="column"
      gap="sm"
      paddingY="0"
      aria-label={ariaLabel ?? (hasText(title) ? undefined : "Summary")}
      aria-labelledby={titleId}
    >
      {hasText(title) || hasText(description) ? (
        <Block as="header" class="domain-summary-header">
          {hasText(title) ? <h2 id={titleId}>{title}</h2> : null}
          {hasText(description) ? (
            <Text tone="muted" size="sm">
              {description}
            </Text>
          ) : null}
        </Block>
      ) : null}
      <Block class="domain-summary-items">
        <For each={items} by={(item) => item.label}>
          {(item) => (
            <Card class="domain-summary-item" padding="sm" variant="default">
              <CardContent>
                <Stat>
                  <StatLabel>{item.label}</StatLabel>
                  <StatValue>
                    <Text as="strong" font="mono" numeric="tabular" size="lg" weight="semibold">
                      {formatDisplayValue(item.value)}
                    </Text>
                  </StatValue>
                  {hasText(item.caption) ? <StatDescription>{item.caption}</StatDescription> : null}
                </Stat>
              </CardContent>
            </Card>
          )}
        </For>
      </Block>
    </Section>
  );
}
