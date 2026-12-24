import { task } from "@askrjs/askr/resources";
import { Block, Main } from "@askrjs/themes/components";
import OperatorBreadcrumbs from "./operator-breadcrumbs";

export interface DomainPageFrameProps {
  readonly children?: unknown;
}

export function setPageTitle(title: string) {
  const pageTitle = title.trim();
  document.title = pageTitle ? `${pageTitle} · Fitz Admin` : "Fitz Admin";
}

export function manageRoutePageContext(explicitTitle?: string) {
  if (explicitTitle !== undefined) setPageTitle(explicitTitle);
  document.querySelector<HTMLElement>("#main-content")?.focus({ preventScroll: true });
}

export default function DomainPageFrame({ children }: DomainPageFrameProps) {
  task(() => {
    manageRoutePageContext();
  });

  return (
    <Main
      id="main-content"
      class="domain-page-frame route-transition-surface"
      direction="column"
      paddingY="xl"
      tabIndex={-1}
    >
      <Block direction="column" gap="sm">
        <OperatorBreadcrumbs />

        <Block class="page-frame-main">
          <Block direction="column" gap="sm">
            {children}
          </Block>
        </Block>
      </Block>
    </Main>
  );
}
