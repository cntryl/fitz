import type { StructuredMetricsResponse } from "@/adapters";
import type { MetricFamily, MetricsOverview } from "./metrics-models";
import { sorted } from "@/shared/arrays";
import type { Mutable } from "@/shared/types";
import type { DeepReadonly } from "@/shared/types";

// A family while its samples are still being collected.
type OpenFamily = Mutable<Omit<MetricFamily, "samples">> & {
  samples: MetricFamily["samples"][number][];
};

function ensureFamily(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- this function fills the map.
  families: Map<string, OpenFamily>,
  name: string,
  help: string,
  type: string,
) {
  const baseName = name.replace(/_(bucket|sum|count)$/u, "");
  const existing = families.get(baseName);

  if (existing) {
    existing.help ??= help;
    existing.type ??= type;
    return existing;
  }

  const family: OpenFamily = { help, name: baseName, samples: [], type };
  families.set(baseName, family);
  return family;
}

export function mapStructuredMetrics(
  data: DeepReadonly<StructuredMetricsResponse>,
): MetricsOverview {
  const families = new Map<string, OpenFamily>();

  for (const sample of data.samples) {
    ensureFamily(families, sample.name, sample.help, sample.kind).samples.push({
      labels: sample.labels,
      name: sample.name,
      value: sample.value,
    });
  }

  const raw = JSON.stringify(data, null, 2);
  return {
    families: sorted(families.values(), (left, right) => left.name.localeCompare(right.name)),
    generatedAt: data.generated_at,
    raw,
    scope: data.scope,
  };
}
