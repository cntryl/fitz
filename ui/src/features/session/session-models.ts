export interface SessionState {
  readonly authRequired?: boolean;
  readonly oidcEnabled?: boolean;
  readonly authenticated: boolean;
  readonly routeFamilies: readonly string[];
  readonly routeFamiliesWildcard: boolean;
  readonly username: string;
}

export interface LoginPayload {
  readonly username: string;
  readonly password: string;
}

export interface ActiveSession {
  readonly key: string;
  readonly connectedAt?: string;
  readonly idleSeconds?: number;
  readonly identityClaim?: string;
  readonly identityValue?: string;
  readonly messagesReceived?: number;
  readonly messagesSent?: number;
  readonly remoteAddress?: string;
  readonly routeFamily?: number;
  readonly serviceName?: string;
  readonly sessionId?: string;
  readonly subject?: string;
  readonly transport?: string;
}

export interface ActiveSessionsOverview {
  readonly sessions: readonly ActiveSession[];
}

export interface SignOutResult {
  readonly performed: boolean;
  readonly oidcEnabled?: boolean;
}
