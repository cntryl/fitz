import { apiBody, apiParams, apiv1 } from "@/adapters";
import type { AdminFeaturesResponse } from "@/adapters";
import {
  AppApiError,
  ensureResponseOk,
  unwrapResponse,
  type ServiceRequestOptions,
} from "@/shared/errors/api";
import { mapActiveSessionsOverview, mapLoginPayload, mapSessionResponse } from "./session-mappers";
import type {
  ActiveSessionsOverview,
  LoginPayload,
  SessionState,
  SignOutResult,
} from "./session-models";
import type { DeepReadonly } from "@/shared/types";

export type { LoginPayload, SessionState } from "./session-models";

function openAdminSession(features: DeepReadonly<AdminFeaturesResponse>): SessionState {
  return {
    authRequired: false,
    authenticated: true,
    routeFamilies: features.route_families,
    routeFamiliesWildcard: features.route_families_wildcard,
    username: "",
  };
}

async function getAdminFeatures(
  options: ServiceRequestOptions = {},
): Promise<AdminFeaturesResponse> {
  const response = await apiv1.getAdminFeatures(options);

  return unwrapResponse(response, "Unable to load admin features");
}

async function getCurrentSession(
  options: ServiceRequestOptions = {},
): Promise<SessionState | null> {
  const features = await getAdminFeatures(options);

  if (!features.admin_auth_required) {
    return openAdminSession(features);
  }

  const response = await apiv1.getAdminSession(options);

  if (response.status === 401) {
    return features.admin_oidc_enabled === true
      ? {
          authRequired: true,
          oidcEnabled: true,
          authenticated: false,
          routeFamilies: [],
          routeFamiliesWildcard: false,
          username: "",
        }
      : null;
  }

  return {
    ...mapSessionResponse(unwrapResponse(response, "Unable to load admin session")),
    oidcEnabled: features.admin_oidc_enabled === true,
  };
}

async function signIn(payload: LoginPayload, options: ServiceRequestOptions = {}): Promise<void> {
  const features = await getAdminFeatures(options);

  if (!features.admin_auth_required) {
    return;
  }

  const response = await apiv1.createAdminSession(apiBody(mapLoginPayload(payload), options));

  if (response.status === 401) {
    throw new AppApiError("Invalid username or password", 401, "unauthenticated");
  }

  ensureResponseOk(response, "Unable to sign in");
}

async function signOut(options: ServiceRequestOptions = {}): Promise<SignOutResult> {
  const features = await getAdminFeatures(options);

  if (!features.admin_auth_required) {
    return { performed: false };
  }

  const response = await apiv1.deleteAdminSession(options);

  if (response.status === 401) {
    return { performed: true, oidcEnabled: features.admin_oidc_enabled === true };
  }

  ensureResponseOk(response, "Unable to sign out");
  return { performed: true, oidcEnabled: features.admin_oidc_enabled === true };
}

async function listActiveSessions(
  family = "1",
  options: ServiceRequestOptions = {},
): Promise<ActiveSessionsOverview> {
  const response = await apiv1.listFamilySessions(apiParams({ family }, options));

  return mapActiveSessionsOverview(
    unwrapResponse(response, "Unable to load active sessions").sessions,
  );
}

// Services own app-facing method names and return plain promises/models.
export const sessionService = {
  getAdminFeatures,
  getCurrentSession,
  listActiveSessions,
  signIn,
  signOut,
};
