import type { LoginRequest, SessionInfo, SessionResponse } from "@/adapters";
import type {
  ActiveSession,
  ActiveSessionsOverview,
  LoginPayload,
  SessionState,
} from "./session-models";
import { isPresent } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";

// Explicit mapper boundary: snake_case DTO fields stop here.
export function mapSessionResponse(dto: DeepReadonly<SessionResponse>): SessionState {
  return {
    authRequired: true,
    authenticated: dto.authenticated,
    routeFamilies: dto.route_families,
    routeFamiliesWildcard: dto.route_families_wildcard,
    username: dto.username,
  };
}

export function mapLoginPayload(payload: LoginPayload): LoginRequest {
  return {
    username: payload.username,
    password: payload.password,
  };
}

export function mapActiveSession(dto: Readonly<SessionInfo>): ActiveSession {
  const key = [
    dto.session_id,
    dto.route_family,
    dto.identity_value,
    dto.remote_addr,
    dto.connected_at,
  ]
    .filter((value) => isPresent(value) && value !== "")
    .join(":");

  return {
    key: key || "session",
    connectedAt: dto.connected_at,
    idleSeconds: dto.idle_seconds,
    identityClaim: dto.identity_claim,
    identityValue: dto.identity_value,
    messagesReceived: dto.messages_received,
    messagesSent: dto.messages_sent,
    remoteAddress: dto.remote_addr,
    routeFamily: dto.route_family,
    serviceName: dto.service_name,
    sessionId: dto.session_id,
    subject: dto.subject,
    transport: dto.transport,
  };
}

export function mapActiveSessionsOverview(
  sessions: DeepReadonly<readonly SessionInfo[]>,
): ActiveSessionsOverview {
  return {
    sessions: sessions.map((dto) => mapActiveSession(dto)),
  };
}
