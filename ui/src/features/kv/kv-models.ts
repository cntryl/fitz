export interface KvRealmSummary {
  readonly realm: string;
}

export interface KvStatsSummary {
  readonly commitsFailedTotal: number;
  readonly invalidTransactionRejectsTotal: number;
  readonly operationsPerSecond: number;
  readonly transactionsActive: number;
}

export interface KvOverview {
  readonly realms: readonly KvRealmSummary[];
  readonly stats: KvStatsSummary;
}

export type KvKeyEncoding = "utf8" | "base64";

export interface KvByteValue {
  readonly base64: string;
  readonly lenBytes: number;
  readonly utf8: string | null;
}

export interface KvCommittedValueResult {
  readonly area: string;
  readonly found: boolean;
  readonly key: KvByteValue;
  readonly realm: string;
  readonly resource: string;
  readonly routeFamily: number;
  readonly value: KvByteValue | null;
}

export interface KvCommittedPair {
  readonly key: KvByteValue;
  readonly value: KvByteValue;
}

export interface KvPrefixScanResult {
  readonly area: string;
  readonly hasMore: boolean;
  readonly items: readonly KvCommittedPair[];
  readonly limit: number;
  readonly prefix: KvByteValue;
  readonly realm: string;
  readonly resource: string;
  readonly routeFamily: number;
}

export interface KvRowsResult {
  readonly area: string;
  readonly hasMore: boolean;
  readonly items: readonly KvCommittedPair[];
  readonly limit: number;
  readonly nextCursor: string | null;
  readonly realm: string;
  readonly resource: string;
  readonly routeFamily: number;
  readonly startsWith: KvByteValue;
}

export interface KvCommittedResourceScope {
  readonly area: string;
  readonly realm: string;
  readonly resource: string;
  readonly routeFamily: number;
}

export interface KvResourceScope {
  readonly area: string;
  readonly realm: string;
  readonly resource: string;
}

export interface KvTransaction {
  readonly idleSeconds?: number;
  readonly mode?: string;
  readonly operationsCount?: number;
  readonly startedAt?: string;
  readonly txId?: number;
}

export interface KvResourceDetail {
  readonly estimatedRecordCount: number;
  readonly estimatedStorageBytes: number;
  readonly estimateComplete: boolean;
  readonly measurementsAvailable: boolean;
  readonly readLatencyAvgMs: number;
  readonly readLatencyP95Ms: number;
  readonly transactionsActive: number;
  readonly writeLatencyAvgMs: number;
  readonly writeLatencyP95Ms: number;
}
