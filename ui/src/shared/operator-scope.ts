import { defineScope, readScope } from "@askrjs/askr";
import type { SessionState } from "@/features/session/session-models";
import { isPresent } from "@/shared/present";

const unselectedRouteFamilyId = "";
const routeFamilyPattern = /^\d+$/u;

export interface RouteFamilyOption {
  readonly description: string;
  readonly id: string;
  readonly label: string;
}

export type RouteFamilyLoadState = "loading" | "error" | "empty" | "ready";

export interface OperatorScopeSnapshot {
  readonly retryRouteFamilies: () => void;
  readonly routeFamilies: readonly RouteFamilyOption[];
  readonly routeFamilyError: unknown;
  readonly routeFamilyState: RouteFamilyLoadState;
  readonly routeFamiliesWildcard: boolean;
  readonly selectedRouteFamily: RouteFamilyOption;
  readonly selectedRouteFamilyId: string;
}

const unselectedRouteFamily: RouteFamilyOption = {
  description: "Choose a concrete Route Family before opening the operator workspace.",
  id: unselectedRouteFamilyId,
  label: "Select Route Family",
};

function labelFromRouteFamily(routeFamily: string) {
  return `Route Family ${routeFamily}`;
}

function optionFromSessionRouteFamily(routeFamily: string, openAccess: boolean): RouteFamilyOption {
  return {
    description: openAccess
      ? `Available Route Family ${routeFamily} from admin feature discovery.`
      : `Authorized Route Family ${routeFamily} from the current admin session.`,
    id: routeFamily,
    label: labelFromRouteFamily(routeFamily),
  };
}

function uniqueOptions(options: readonly RouteFamilyOption[]) {
  const seen = new Set<string>();

  return options.filter((option) => {
    if (seen.has(option.id)) return false;
    seen.add(option.id);
    return true;
  });
}

export function routeFamilyLabel(routeFamilyId: string) {
  return useOperatorScope().routeFamilies.find((option) => option.id === routeFamilyId)?.label;
}

export function parseConcreteRouteFamilyId(routeFamilyId: string) {
  return routeFamilyPattern.test(routeFamilyId) ? Number(routeFamilyId) : null;
}

export function createOperatorScopeSnapshot(
  session: SessionState | null | undefined,
  selectedRouteFamilyId: string,
  load: {
    readonly error?: unknown;
    readonly loading?: boolean;
    readonly retry?: () => void;
  } = {},
): OperatorScopeSnapshot {
  const openAccess = session?.authRequired === false;
  const sessionFamilies =
    session?.routeFamilies
      ?.filter((routeFamily) => routeFamilyPattern.test(routeFamily))
      .map((routeFamily) => optionFromSessionRouteFamily(routeFamily, openAccess)) ?? [];
  const routeFamiliesWildcard = session?.routeFamiliesWildcard === true;
  const routeFamilies = uniqueOptions(sessionFamilies);
  const selectedRouteFamily =
    routeFamilies.find((option) => option.id === selectedRouteFamilyId) ?? unselectedRouteFamily;
  const routeFamilyState: RouteFamilyLoadState =
    routeFamilies.length > 0
      ? "ready"
      : load.loading === true
        ? "loading"
        : isPresent(load.error)
          ? "error"
          : "empty";

  return {
    retryRouteFamilies: load.retry ?? (() => {}),
    routeFamilies,
    routeFamilyError: load.error ?? null,
    routeFamilyState,
    routeFamiliesWildcard,
    selectedRouteFamily,
    selectedRouteFamilyId: selectedRouteFamily.id,
  };
}

const defaultOperatorScope: OperatorScopeSnapshot = {
  retryRouteFamilies: () => {},
  routeFamilies: [],
  routeFamilyError: null,
  routeFamilyState: "empty",
  routeFamiliesWildcard: false,
  selectedRouteFamily: unselectedRouteFamily,
  selectedRouteFamilyId: unselectedRouteFamily.id,
};

export const OperatorScope = defineScope(defaultOperatorScope);

export function useOperatorScope(): OperatorScopeSnapshot {
  return readScope(OperatorScope);
}
