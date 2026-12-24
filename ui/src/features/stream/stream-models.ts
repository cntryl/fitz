export interface StreamRealmSummary {
  readonly realm: string;
}

export interface StreamLagBucketsSummary {
  readonly caughtUp: number;
  readonly over100: number;
  readonly under10: number;
  readonly under100: number;
}

export interface StreamStatsSummary {
  readonly eventsTotal: number;
  readonly operationsPerSecond: number;
  readonly watermarkLagBuckets: StreamLagBucketsSummary;
  readonly streamsActive: number;
  readonly subscriptionsActive: number;
}

export interface StreamOverview {
  readonly realms: readonly StreamRealmSummary[];
  readonly stats: StreamStatsSummary;
}

export interface StreamRealmRollup {
  readonly areaCount: number;
  readonly areas: ReadonlyArray<{
    readonly area: string;
    readonly resources: readonly string[];
  }>;
  readonly familyWatermarks: ReadonlyArray<{
    readonly family: number;
    readonly watermark: number;
  }>;
  readonly realm: string;
  readonly resourceCount: number;
}

export interface StreamAreaRollup {
  readonly area: string;
  readonly familyWatermarks: ReadonlyArray<{
    readonly family: number;
    readonly watermark: number;
  }>;
  readonly realm: string;
  readonly resourceCount: number;
  readonly resources: readonly string[];
}

export interface StreamRecordSearchRequest {
  readonly area?: string;
  readonly discriminator?: string;
  readonly fromOffset?: number;
  readonly limit?: number;
  readonly realm?: string;
  readonly resource?: string;
  readonly routeFamily: number | string;
}
