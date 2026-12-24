import { For } from "@askrjs/askr/control";
import { currentRoute, Link } from "@askrjs/askr/router";
import {
  Breadcrumb,
  BreadcrumbPage,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbSeparator,
} from "@askrjs/themes/components";
import { useOperatorScope } from "@/shared/operator-scope";
import {
  adminChildHref,
  adminHref,
  contentPathFromRouteFamilyPath,
  domainHref,
  domainScopeHref,
  domainTitleForSegment,
  isDomainSegment,
  routeFamilyFromPath,
  shellLinks,
} from "@/shared/navigation/domains";
import { routeNames } from "@/shared/navigation/route-names";
import { hasText } from "@/shared/present";

const shellTitles = new Map(shellLinks.map((link) => [link.href, link.title]));

function decodeSegment(value: string | undefined) {
  if (!hasText(value)) {
    return null;
  }

  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function routeCrumbs(
  path: string,
  params: Readonly<Record<string, string | undefined>>,
  family: string,
) {
  const parts = path.split("/").filter(Boolean);
  const first = parts[0] ?? "";

  if (path === "/" || path === "/admin") {
    return [{ href: adminHref(family), label: "Overview" }];
  }

  if (path === "/diagnostics") {
    return [{ href: adminChildHref("diagnostics", family), label: "Diagnostics" }];
  }

  if (path === "/metrics") {
    return [{ href: adminChildHref("metrics", family), label: "Metrics" }];
  }

  if (path === "/sessions") {
    return [{ href: adminChildHref("sessions", family), label: "Sessions" }];
  }

  if (isDomainSegment(first)) {
    const crumbs = [{ href: domainHref(first, family), label: domainTitleForSegment(first) }];
    const realm = params.realm ?? decodeSegment(parts[1]);
    const area = params.area ?? decodeSegment(parts[2]);
    const resource = params.resource ?? decodeSegment(parts[3]);
    const operation = params.operation ?? decodeSegment(parts[4]);

    if (hasText(realm)) {
      crumbs.push({ href: domainScopeHref(first, { realm }, family), label: `Realm: ${realm}` });
    }
    if (hasText(area)) {
      crumbs.push({
        href: domainScopeHref(first, { area, realm: realm ?? undefined }, family),
        label: `Area: ${area}`,
      });
    }
    if (hasText(resource)) {
      crumbs.push({
        href: domainScopeHref(
          first,
          {
            area: area ?? undefined,
            realm: realm ?? undefined,
            resource,
          },
          family,
        ),
        label: `Resource: ${resource}`,
      });
    }
    if (hasText(operation)) crumbs.push({ href: path, label: operation });

    return crumbs;
  }

  return [{ href: path, label: shellTitles.get(path) ?? "Workspace" }];
}

export default function OperatorBreadcrumbs() {
  const route = currentRoute();
  const operator = useOperatorScope();
  const family = routeFamilyFromPath(route.path) ?? operator.selectedRouteFamilyId;
  const contentPath = contentPathFromRouteFamilyPath(route.path);
  const crumbs = [
    { href: adminHref(family), label: operator.selectedRouteFamily.label },
    ...routeCrumbs(contentPath, routeNames(route), family),
  ];

  return (
    <Breadcrumb class="operator-breadcrumbs" aria-label="Resource hierarchy">
      <BreadcrumbList>
        <For each={crumbs} by={(crumb) => `${crumb.href}:${crumb.label}`}>
          {(crumb, index) => {
            const isLast = index() === crumbs.length - 1;

            return (
              <BreadcrumbItem>
                {isLast ? (
                  <BreadcrumbPage>{crumb.label}</BreadcrumbPage>
                ) : (
                  <BreadcrumbLink asChild>
                    <Link href={crumb.href}>{crumb.label}</Link>
                  </BreadcrumbLink>
                )}
                {isLast ? null : <BreadcrumbSeparator />}
              </BreadcrumbItem>
            );
          }}
        </For>
      </BreadcrumbList>
    </Breadcrumb>
  );
}
