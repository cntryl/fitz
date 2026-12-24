import type { Unanswered } from "@/shared/unanswered";

export interface RpcRealmSummary {
  readonly realm: string;
}

export interface RpcStatsSummary {
  readonly invalidSequenceErrorsDroppedTotal: number;
  readonly invalidSequenceErrorsForwardedTotal: number;
  readonly invalidSequenceResponsesTotal: number;
  readonly failureTotal: number;
  readonly operationsPerSecond: number;
  readonly requestsPending: number;
  readonly pendingRoutesActive: number;
  readonly responsesDroppedClosedCallerTotal: number;
  readonly responsesMissingPendingTotal: number;
  readonly requestTimeoutsTotal: number;
  readonly workersRegistered: number;
}

export interface RpcOverview {
  readonly realms: readonly RpcRealmSummary[];
  readonly stats: RpcStatsSummary;
}

export interface RpcAreaInventory {
  readonly areas: ReadonlyArray<{
    readonly area: string;
    readonly realm: string;
    readonly resources: readonly string[];
  }>;
  readonly realm: string;
}

export interface RpcResourceInventory {
  readonly area: string;
  readonly realm: string;
  readonly resources: readonly string[];
}

export interface RpcResourceOperationRows {
  readonly unanswered?: Unanswered;
  readonly area: string;
  readonly operations: ReadonlyArray<{
    readonly averageLatencyMs: number | null;
    readonly operation: string;
    readonly pendingRequests: number;
    readonly requestsHandled: number | null;
    readonly workers: number;
  }>;
  readonly realm: string;
  readonly resource: string;
  readonly totalPendingRequests: number;
  readonly totalWorkers: number;
}

export interface RpcOperationView {
  readonly calls: import("@/adapters").RpcCallObservationList;
  readonly detail: import("@/adapters").RpcOperationDetail;
}

export interface RpcCallSearchRequest {
  readonly area?: string;
  readonly correlationId?: string;
  readonly limit?: number;
  readonly operation?: string;
  readonly query?: string;
  readonly realm?: string;
  readonly resource?: string;
  readonly routeFamily: number | string;
}

/** Handled counts sum the current exact-name workers; wildcard workers cannot be attributed. */
export const RPC_HANDLED_CAPTION = "Current exact-name workers only; excludes wildcard workers";
