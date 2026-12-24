import { state } from "@askrjs/askr";
import { For } from "@askrjs/askr/control";
import { watch } from "@askrjs/askr/resources";
import { currentRoute, Link, navigate } from "@askrjs/askr/router";
import {
  ChevronDownIcon,
  LogOutIcon,
  MenuIcon,
  MoonIcon,
  NetworkIcon,
  SunIcon,
} from "@askrjs/lucide";
import { Block, Brand, BrandLabel, Button, Container, Grid, Text } from "@askrjs/themes/components";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuPortal,
  DropdownMenuTrigger,
} from "@askrjs/themes/components";
import {
  Header,
  NavBrand,
  NavGroup,
  Navbar,
  Sidebar,
  SidebarContent,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
} from "@askrjs/themes/components";
import { ThemeToggle } from "@askrjs/themes/theme";
import AppFooter from "@/components/shared/app-footer";
import { createCurrentSessionQuery } from "@/features/session/session-query";
import {
  adminHref,
  contentPathFromRouteFamilyPath,
  type DomainLink,
  domainLinks,
  pathWithRouteFamily,
  routeFamilyFromPath,
  routeFamilyLinks,
  type ShellLink,
  shellLinks,
} from "@/shared/navigation/domains";
import { loginHref } from "@/shared/navigation/login-href";
import {
  createOperatorScopeSnapshot,
  OperatorScope,
  type RouteFamilyOption,
} from "@/shared/operator-scope";
import { routeFamilyIconSlot } from "@/shared/route-family-appearance";
import RouteFamilySelectorPage, { RouteFamilyNotFoundPage } from "./route-family";
import type { DeepReadonly } from "@/shared/types";

const workspaceLinks = shellLinks.filter(
  (link) =>
    link.title === "Overview" ||
    link.title === "Sessions" ||
    link.title === "Diagnostics" ||
    link.title === "Metrics",
);
const sidebarDomainLinks = domainLinks.toSorted((first, second) =>
  first.title.localeCompare(second.title),
);

function isActiveShellLink(currentPath: string, href: string, exact: boolean) {
  const routePath = contentPathFromRouteFamilyPath(currentPath);
  const linkPath = contentPathFromRouteFamilyPath(href);

  return exact
    ? routePath === linkPath
    : routePath === linkPath || routePath.startsWith(`${linkPath}/`);
}

function RouteFamilyMenuItem({
  family,
  href,
  onNavigate,
}: {
  readonly family: RouteFamilyOption;
  readonly href: string;
  readonly onNavigate: () => void;
}) {
  return (
    <DropdownMenuItem
      class="operator-route-family-option"
      data-route-family={family.id}
      onSelect={() => {
        onNavigate();
        navigate(href);
      }}
    >
      <NetworkIcon
        class="route-family-icon"
        data-route-family-identity={routeFamilyIconSlot(family.id)}
        size={16}
        aria-hidden="true"
      />
      <span>{family.label}</span>
    </DropdownMenuItem>
  );
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- the link carries an icon component, which is a mutable function object.
function ScopedSidebarMenuItem({
  exact,
  link,
  onNavigate,
}: DeepReadonly<{
  readonly exact: boolean;
  readonly link: DomainLink | ShellLink;
  readonly onNavigate: () => void;
}>) {
  const route = currentRoute();
  const family = routeFamilyFromPath(route.path) ?? "";
  const active = isActiveShellLink(route.path, link.href, exact);

  return (
    <SidebarMenuItem>
      <SidebarMenuButton active={active} asChild>
        <Link
          href={pathWithRouteFamily(link.href, family)}
          onClick={onNavigate}
          aria-current={active ? "page" : undefined}
        >
          <link.icon size={16} aria-hidden="true" />
          <Text as="span" size="sm" weight="medium">
            {link.title}
          </Text>
        </Link>
      </SidebarMenuButton>
    </SidebarMenuItem>
  );
}

interface RouteFamilyGroup {
  readonly operator: ReturnType<typeof createOperatorScopeSnapshot>;
  readonly familyHref: (family: string) => string;
  readonly open: boolean;
  readonly setOpen: (open: boolean) => void;
  readonly onNavigate: () => void;
}

function renderRouteFamilyGroup({
  operator,
  familyHref,
  open,
  setOpen,
  onNavigate,
}: DeepReadonly<RouteFamilyGroup>) {
  const { selectedRouteFamily } = operator;

  return (
    <SidebarGroup>
      <SidebarGroupLabel>Route Family</SidebarGroupLabel>
      <SidebarGroupContent>
        <DropdownMenu open={open} onOpenChange={setOpen}>
          <DropdownMenuTrigger
            class="operator-route-family-trigger"
            aria-label="Route Family selector"
          >
            <NetworkIcon
              class="route-family-icon"
              data-route-family-identity={routeFamilyIconSlot(selectedRouteFamily.id)}
              size={16}
              aria-hidden="true"
            />
            <Text as="span" size="sm" weight="medium">
              {selectedRouteFamily.label}
            </Text>
            <ChevronDownIcon size={14} aria-hidden="true" />
          </DropdownMenuTrigger>
          <DropdownMenuPortal>
            <DropdownMenuContent align="start" sideOffset={8}>
              <DropdownMenuLabel>Route Family</DropdownMenuLabel>
              <For each={operator.routeFamilies} by={(family) => family.id}>
                {(family) => (
                  <RouteFamilyMenuItem
                    family={family}
                    href={familyHref(family.id)}
                    onNavigate={onNavigate}
                  />
                )}
              </For>
              {operator.routeFamilyState === "loading" ? (
                <DropdownMenuItem disabled>Loading Route Families…</DropdownMenuItem>
              ) : null}
              {operator.routeFamilyState === "error" ? (
                <DropdownMenuItem onSelect={operator.retryRouteFamilies}>
                  Retry Route Families
                </DropdownMenuItem>
              ) : null}
              {operator.routeFamilyState === "empty" ? (
                <DropdownMenuItem disabled>No Route Families available</DropdownMenuItem>
              ) : null}
            </DropdownMenuContent>
          </DropdownMenuPortal>
        </DropdownMenu>
      </SidebarGroupContent>
    </SidebarGroup>
  );
}

type SidebarKeyEvent = Readonly<Pick<KeyboardEvent, "key" | "defaultPrevented" | "currentTarget">>;

/** Closes what is innermost and gives the focus back to what opened it. */
function closeOnEscape(event: SidebarKeyEvent, closeNavigation: () => void) {
  // The Route Family menu answers its own Escape; the navigation around it stays.
  if (event.key !== "Escape" || event.defaultPrevented) return;
  closeNavigation();
  if (event.currentTarget instanceof Element) {
    event.currentTarget.querySelector<HTMLElement>(".operator-sidebar-toggle")?.focus();
  }
}

function OperatorNavigation({
  operator,
}: {
  readonly operator: ReturnType<typeof createOperatorScopeSnapshot>;
}) {
  const [navigationOpen, setNavigationOpen] = state(false);
  const [routeFamilyMenuOpen, setRouteFamilyMenuOpen] = state(false);
  const familyHref = routeFamilyLinks(currentRoute());

  function closeMobileNavigation() {
    setNavigationOpen(false);
  }

  function selectRouteFamily() {
    setRouteFamilyMenuOpen(false);
    closeMobileNavigation();
  }

  return (
    <Sidebar
      class="operator-sidebar"
      collapsible="none"
      minHeight="auto"
      padding="md"
      borderRight={false}
      shrink={false}
      width="full"
      aria-label="Primary navigation"
      role="navigation"
      onKeyDown={(event: SidebarKeyEvent) => {
        if (navigationOpen()) closeOnEscape(event, closeMobileNavigation);
      }}
    >
      <Button
        class="operator-sidebar-toggle"
        variant="outline"
        aria-controls="operator-sidebar-panel"
        aria-expanded={navigationOpen() ? "true" : "false"}
        aria-label="Navigation menu"
        onPress={() => {
          setNavigationOpen((open) => !open);
        }}
      >
        <MenuIcon size={16} />
        <span>Navigation</span>
      </Button>

      <div
        class="operator-sidebar-panel"
        id="operator-sidebar-panel"
        data-open={navigationOpen() ? "true" : undefined}
      >
        <SidebarContent>
          {renderRouteFamilyGroup({
            operator,
            familyHref,
            open: routeFamilyMenuOpen(),
            setOpen: setRouteFamilyMenuOpen,
            onNavigate: selectRouteFamily,
          })}

          <SidebarGroup>
            <SidebarGroupLabel>Workspace</SidebarGroupLabel>
            <SidebarGroupContent>
              <SidebarMenu>
                <For each={workspaceLinks} by={(link) => link.href}>
                  {(link) => (
                    <ScopedSidebarMenuItem
                      exact={link.title === "Overview"}
                      link={link}
                      onNavigate={closeMobileNavigation}
                    />
                  )}
                </For>
              </SidebarMenu>
            </SidebarGroupContent>
          </SidebarGroup>

          <SidebarGroup>
            <SidebarGroupLabel>Domains</SidebarGroupLabel>
            <SidebarGroupContent>
              <SidebarMenu>
                <For each={sidebarDomainLinks} by={(link) => link.href}>
                  {(link) => (
                    <ScopedSidebarMenuItem
                      exact={false}
                      link={link}
                      onNavigate={closeMobileNavigation}
                    />
                  )}
                </For>
              </SidebarMenu>
            </SidebarGroupContent>
          </SidebarGroup>
        </SidebarContent>
      </div>
    </Sidebar>
  );
}

function WorkspaceShell({
  children,
  operator,
}: {
  readonly children?: unknown;
  readonly operator: ReturnType<typeof createOperatorScopeSnapshot>;
}) {
  return (
    <Grid class="operator-shell-layout" gap="md" align="start">
      <OperatorNavigation operator={operator} />
      <div class="route-transition-surface">{children}</div>
    </Grid>
  );
}

export default function Layout({ children }: { readonly children?: unknown }) {
  const route = currentRoute();
  const currentSession = createCurrentSessionQuery();
  const activeRouteFamilyId = routeFamilyFromPath(route.path) ?? "";
  const operator = createOperatorScopeSnapshot(currentSession.data, activeRouteFamilyId, {
    error: currentSession.error,
    // The answer from before a sign-in names no family. It says nothing while a new one is asked for.
    loading:
      currentSession.loading || (currentSession.refreshing && !currentSession.data?.authenticated),
    retry: () => {
      void currentSession.refresh();
    },
  });
  const scopedFamily = operator.selectedRouteFamilyId;
  const hasRouteFamilyScope =
    activeRouteFamilyId !== "" && operator.selectedRouteFamilyId === activeRouteFamilyId;
  // Not while the session loads, when it cannot be loaded, or once it has expired.
  const sessionDiscovered = currentSession.data?.authenticated === true;
  const routeFamilyNotFound =
    activeRouteFamilyId !== "" && sessionDiscovered && !hasRouteFamilyScope;

  // The route guard let this page open, so the session ended after that. After a
  // sign-in, the answer from before it stays until a refresh has succeeded.
  watch(
    () =>
      currentSession.data?.authenticated === false &&
      !currentSession.refreshing &&
      !currentSession.error,
    (expired) => {
      if (expired) navigate(loginHref(), { history: "replace" });
    },
  );

  return (
    <OperatorScope value={operator}>
      <Block class="operator-context-root" minHeight="screen">
        <a class="skip-link" href="#main-content">
          Skip to main content
        </a>

        <Header sticky class="operator-shell-header">
          <Container>
            <Navbar class="operator-shell-navbar" aria-label="Operator context">
              <NavBrand>
                <Brand asChild>
                  <Link
                    href={hasRouteFamilyScope ? adminHref(scopedFamily) : "/admin"}
                    aria-label="Fitz admin home"
                  >
                    <img
                      class="fitz-brand-logo"
                      src="/assets/logos/fitz-logo-128x128.png"
                      alt=""
                      width={28}
                      height={28}
                      aria-hidden="true"
                    />
                    <BrandLabel>Fitz Admin</BrandLabel>
                  </Link>
                </Brand>
              </NavBrand>

              <NavGroup align="end" aria-label="View controls" role="group">
                <ThemeToggle
                  aria-label="Toggle color theme"
                  variant="ghost"
                  size="icon"
                  lightIcon={<SunIcon size={16} />}
                  darkIcon={<MoonIcon size={16} />}
                />
                {currentSession.data?.authenticated === true &&
                currentSession.data.authRequired !== false ? (
                  <Button asChild variant="ghost" size="icon">
                    <Link href="/logout" aria-label="Sign out" title="Sign out">
                      <LogOutIcon size={16} aria-hidden="true" />
                    </Link>
                  </Button>
                ) : null}
              </NavGroup>
            </Navbar>
          </Container>
        </Header>

        <Container class="operator-shell-workspace" direction="column" paddingY="0" grow>
          {hasRouteFamilyScope ? (
            <WorkspaceShell operator={operator}>{children}</WorkspaceShell>
          ) : routeFamilyNotFound ? (
            <RouteFamilyNotFoundPage />
          ) : (
            <RouteFamilySelectorPage />
          )}
        </Container>

        <AppFooter />
      </Block>
    </OperatorScope>
  );
}
