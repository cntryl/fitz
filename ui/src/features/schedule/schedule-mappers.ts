import type { RealmEntry, ScheduleStats } from "@/adapters";
import type {
  ScheduleOverview,
  ScheduleRealmSummary,
  ScheduleStatsSummary,
} from "./schedule-models";
import type { DeepReadonly } from "@/shared/types";

export function mapScheduleRealm(dto: Readonly<RealmEntry>): ScheduleRealmSummary {
  return {
    realm: dto.realm,
  };
}

export function mapScheduleStats(dto: DeepReadonly<ScheduleStats>): ScheduleStatsSummary {
  return {
    ackFailuresTotal: dto.ack_failures_total,
    cancelPersistenceFailuresTotal: dto.cancel_persistence_failures_total,
    createPersistenceFailuresTotal: dto.create_persistence_failures_total,
    executionsPerMinute: dto.executions_per_minute,
    notifyFailuresTotal: dto.notify_failures_total,
    overdueNormalizationsTotal: dto.overdue_normalizations_total,
    pendingFireClaims: dto.pending_fire_claims,
    schedulesActive: dto.schedules_active,
    subscriptionsActive: dto.subscriptions_active,
    upsertPersistenceFailuresTotal: dto.upsert_persistence_failures_total,
  };
}

export function mapScheduleOverview(
  realms: DeepReadonly<readonly RealmEntry[]>,
  stats: DeepReadonly<ScheduleStats>,
): ScheduleOverview {
  return {
    realms: realms.map((dto) => mapScheduleRealm(dto)),
    stats: mapScheduleStats(stats),
  };
}
