import { For } from "@askrjs/askr/control";
import { Link } from "@askrjs/askr/router";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@askrjs/themes/components";
import type { DomainLink } from "@/shared/navigation/domains";
import type { DeepReadonly } from "@/shared/types";

export interface DomainIndexProps {
  readonly title: string;
  readonly description: string;
  readonly links: readonly DomainLink[];
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- the links carry icon components, which are mutable function objects.
export default function DomainIndex({ title, description, links }: DeepReadonly<DomainIndexProps>) {
  return (
    <Card padding="sm" variant="default">
      <CardHeader>
        <CardTitle titleAs="h2">{title}</CardTitle>
        <CardDescription>{description}</CardDescription>
      </CardHeader>
      <CardContent>
        <nav aria-label={title}>
          <ul class="domain-link-list">
            <For each={links} by={(link) => link.href}>
              {(link) => (
                <li>
                  <Link href={link.href} class="domain-link-row">
                    <span class="domain-link-title">
                      <link.icon size={16} />
                      {link.title}
                    </span>
                    <span>{link.description}</span>
                  </Link>
                </li>
              )}
            </For>
          </ul>
        </nav>
      </CardContent>
    </Card>
  );
}
