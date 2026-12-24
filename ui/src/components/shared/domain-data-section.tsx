import type { JSXElement } from "@askrjs/askr/foundations/structures";
import { Block, Section, Text } from "@askrjs/themes/components";
import { hasText } from "@/shared/present";

export interface DomainDataSectionProps {
  actions?: JSXElement | null;
  children: JSXElement;
  class?: string;
  description?: string;
  id: string;
  title: string;
}

export default function DomainDataSection({
  actions,
  children,
  class: className,
  description,
  id,
  title,
}: DomainDataSectionProps) {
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
