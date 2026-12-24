export interface NoticeRealmSummary {
  readonly realm: string;
}

export interface NoticeStatsSummary {
  readonly publishesPerSecond: number;
  readonly deliveryDropsTotal: number;
  readonly routesActive: number;
  readonly wildcardLimitRejectsTotal: number;
  readonly subscriptionsActive: number;
  readonly maxRouteSubscribers: number;
}

export interface NoticeOverview {
  readonly realms: readonly NoticeRealmSummary[];
  readonly stats: NoticeStatsSummary;
}

export interface NoticeRealmAreaSummary {
  readonly area: string;
  readonly realm: string;
  readonly resources: readonly string[];
}

export interface NoticeRealmInventory {
  readonly realm: string;
  readonly areas: readonly NoticeRealmAreaSummary[];
}

export interface NoticeAreaResourceRows {
  readonly area: string;
  readonly realm: string;
  readonly resources: readonly string[];
}

export interface NoticeDeliveryRow {
  readonly area: string;
  readonly notificationsReceived: number;
  readonly publishesPerMinute: number;
  readonly publishesTotal: number;
  readonly realm: string;
  readonly resource: string;
  readonly route: string;
  readonly sessionId: string | null;
  readonly status: string;
  readonly subscriptionId: number | null;
}

export interface NoticeDeliveryRows {
  readonly area: string;
  readonly limit: number;
  readonly observationsReturned: number;
  readonly observations: readonly NoticeDeliveryRow[];
  readonly realm: string;
  readonly routeFamily: number;
}

export interface NoticeResourceOperationRow {
  readonly operation: string;
  readonly route: string;
  readonly activeSubscribers: number;
  readonly rollingMessageCount: number;
  readonly latencyMs: number | null;
}

export interface NoticeResourceOperationRows {
  readonly area: string;
  readonly limit: number;
  readonly observationsReturned: number;
  readonly operations: readonly NoticeResourceOperationRow[];
  readonly realm: string;
  readonly resource: string;
  readonly routeFamily: number;
}

export interface NoticeDeliverySearchRequest {
  readonly area?: string;
  readonly limit?: number;
  readonly query?: string;
  readonly realm?: string;
  readonly resource?: string;
  readonly operation?: string;
  readonly routeFamily?: number | string;
}
