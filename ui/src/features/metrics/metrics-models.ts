import type { Unanswered } from "@/shared/unanswered";

export interface MetricSample {
  readonly labels: Readonly<Record<string, string>>;
  readonly name: string;
  readonly value: number;
}

export interface MetricFamily {
  readonly help?: string;
  readonly name: string;
  readonly samples: readonly MetricSample[];
  readonly type?: string;
}

export interface MetricsOverview {
  readonly unanswered?: Unanswered;
  readonly families: readonly MetricFamily[];
  readonly generatedAt: number;
  readonly raw: string;
  readonly scope: "all" | "family";
}
