import type { RealmEntry, RpcStats } from "@/adapters";
import type { RpcOverview, RpcRealmSummary, RpcStatsSummary } from "./rpc-models";
import type { DeepReadonly } from "@/shared/types";

export function mapRpcRealm(dto: Readonly<RealmEntry>): RpcRealmSummary {
  return {
    realm: dto.realm,
  };
}

export function mapRpcStats(dto: DeepReadonly<RpcStats>): RpcStatsSummary {
  return {
    invalidSequenceErrorsDroppedTotal: dto.invalid_sequence_errors_dropped_total,
    invalidSequenceErrorsForwardedTotal: dto.invalid_sequence_errors_forwarded_total,
    invalidSequenceResponsesTotal: dto.invalid_sequence_responses_total,
    failureTotal: dto.failure_total,
    operationsPerSecond: dto.operations_per_second,
    requestsPending: dto.requests_pending,
    pendingRoutesActive: dto.pending_routes_active,
    responsesDroppedClosedCallerTotal: dto.responses_dropped_closed_caller_total,
    responsesMissingPendingTotal: dto.responses_missing_pending_total,
    requestTimeoutsTotal: dto.request_timeouts_total,
    workersRegistered: dto.workers_registered,
  };
}

export function mapRpcOverview(
  realms: DeepReadonly<readonly RealmEntry[]>,
  stats: DeepReadonly<RpcStats>,
): RpcOverview {
  return {
    realms: realms.map((dto) => mapRpcRealm(dto)),
    stats: mapRpcStats(stats),
  };
}
