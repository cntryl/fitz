export interface LeaseRealmSummary {
  readonly realm: string;
}

export interface LeaseStatsSummary {
  readonly acquireTimeoutsTotal: number;
  readonly forcedReleasesTotal: number;
  readonly invalidTokenRejectsTotal: number;
  readonly leasesActive: number;
  readonly operationsPerSecond: number;
  readonly oldestLeaseAgeSeconds: number;
  readonly waiterDepth: number;
}

export interface LeaseOverview {
  readonly realms: readonly LeaseRealmSummary[];
  readonly stats: LeaseStatsSummary;
}

export interface LeaseAreaSummary {
  readonly area: string;
  readonly realm: string;
  readonly resources: readonly string[];
}

export interface LeaseRealmInventory {
  readonly realm: string;
  readonly areas: readonly LeaseAreaSummary[];
}

export interface LeaseAreaResourceRows {
  readonly area: string;
  readonly realm: string;
  readonly resources: readonly string[];
}

export type LeaseSearchState = "owned" | "waiting" | "contention";
export type LeaseOwnershipRowState = "owned" | "owned_with_waiters" | "waiting";

export interface LeaseSearchRequest {
  readonly area?: string;
  readonly limit?: number;
  readonly owner?: string;
  readonly realm?: string;
  readonly resource?: string;
  readonly state?: LeaseSearchState;
  readonly routeFamily?: number | string;
}

export type LeaseOwnershipSearchRequest = LeaseSearchRequest;

export interface LeaseOwnershipSearchRow {
  readonly acquiredAt: string | null;
  readonly ageSeconds: number | null;
  readonly area: string;
  readonly expiresAt: string | null;
  readonly ownerId: string | null;
  readonly ownerSessionId: string | null;
  readonly pendingWaiters: number;
  readonly queuedToken: number | null;
  readonly realm: string;
  readonly resource: string;
  readonly routeFamily: number;
  readonly state: LeaseOwnershipRowState;
}

export interface LeaseRemainingLifetime {
  readonly label: string;
  readonly remainingSeconds: number | null;
  readonly status: "active" | "expired" | "missing";
}

export interface LeaseOwnershipSearchResult {
  readonly items: readonly LeaseOwnershipSearchRow[];
  readonly limit: number;
  readonly routeFamily: number;
}

export interface LeaseOwnershipSearchScope {
  readonly area: string;
  readonly realm: string;
  readonly resource: string;
}
