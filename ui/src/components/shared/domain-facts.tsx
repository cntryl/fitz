import { For } from "@askrjs/askr/control";

export interface DomainFact {
  readonly label: string;
  readonly title?: string;
  readonly value: number | string;
}

export interface DomainFactsProps {
  readonly id: string;
  readonly items: readonly DomainFact[];
  readonly title: string;
}

export default function DomainFacts({ id, items, title }: DomainFactsProps) {
  return (
    <section class="domain-facts-section" aria-labelledby={id}>
      <h2 id={id}>{title}</h2>
      <dl class="domain-facts">
        <For each={items} by={(item) => item.label}>
          {(item) => (
            <div class="domain-fact">
              <dt>{item.label}</dt>
              <dd title={item.title}>{item.value}</dd>
            </div>
          )}
        </For>
      </dl>
    </section>
  );
}
