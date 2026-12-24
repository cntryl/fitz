export interface ScheduleRealmSummary {
  readonly realm: string;
}

export interface ScheduleStatsSummary {
  readonly ackFailuresTotal: number;
  readonly cancelPersistenceFailuresTotal: number;
  readonly createPersistenceFailuresTotal: number;
  readonly executionsPerMinute: number;
  readonly notifyFailuresTotal: number;
  readonly overdueNormalizationsTotal: number;
  readonly pendingFireClaims: number;
  readonly schedulesActive: number;
  readonly subscriptionsActive: number;
  readonly upsertPersistenceFailuresTotal: number;
}

export interface ScheduleOverview {
  readonly realms: readonly ScheduleRealmSummary[];
  readonly stats: ScheduleStatsSummary;
}

export interface ScheduleRealmInventory {
  readonly areas: ReadonlyArray<{
    readonly area: string;
    readonly resources: readonly string[];
  }>;
  readonly realm: string;
  readonly resourceCount: number;
}

export interface ScheduleAreaInventory {
  readonly area: string;
  readonly realm: string;
  readonly resources: readonly string[];
  readonly resourceCount: number;
}

export interface ScheduleResourceView {
  readonly detail: import("@/adapters").ScheduleResourceDetail;
  readonly executionObservations: import("@/adapters").ScheduleExecutionObservationList;
}

export interface ScheduleOperationView {
  readonly executionObservations: import("@/adapters").ScheduleExecutionObservationList;
  readonly missedHandoffs: import("@/adapters").ScheduleMissedObservationList;
}

export interface ScheduleExecutionObservationRequest {
  readonly area: string;
  readonly limit?: number;
  readonly offset?: number;
  readonly operation?: string;
  readonly realm: string;
  readonly resource: string;
  readonly routeFamily: number | string;
}

export interface ScheduleMissedObservationRequest {
  readonly area?: string;
  readonly limit?: number;
  readonly operation?: string;
  readonly realm?: string;
  readonly resource?: string;
  readonly routeFamily: number | string;
}
