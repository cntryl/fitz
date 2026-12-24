import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { Block, Section, Text } from "@askrjs/themes/components";
import { hasText } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";

export interface DomainDataSectionProps {
  readonly actions?: JSXElement | null;
  readonly children: JSXElement;
  readonly class?: string;
  readonly description?: string;
  readonly id: string;
  readonly title: string;
}

export default function DomainDataSection({
  actions,
  children,
  class: className,
  description,
  id,
  title,
}: DeepReadonly<DomainDataSectionProps>) {
  return (
    <Section
      class={`domain-data-section${hasText(className) ? ` ${className}` : ""}`}
      aria-labelledby={id}
      direction="column"
      gap="sm"
      paddingY="0"
    >
      <Block as="header" class="domain-section-header">
        <Block direction="column" gap="xs">
          <h2 id={id}>{title}</h2>
          {hasText(description) ? (
            <Text tone="muted" size="sm">
              {description}
            </Text>
          ) : null}
        </Block>
        {actions ? (
          <Block direction="row" align="center" gap="sm" wrap>
            {actions}
          </Block>
        ) : null}
      </Block>
      {children}
    </Section>
  );
}
