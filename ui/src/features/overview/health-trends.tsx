import { selector, state } from "@askrjs/askr";
import { For } from "@askrjs/askr/control";
import { watch } from "@askrjs/askr/resources";
import { createPlot } from "@askrjs/charts";
import { Button } from "@askrjs/themes/components";
import type { SystemOverview } from "@/features/system/system-models";
import { appConfig } from "@/shared/config";
import { formatCount, formatNumber } from "@/shared/format";
import { recordHealth, type HealthSample } from "./health-history";
import { lastOf } from "@/shared/arrays";
import type { DeepReadonly } from "@/shared/types";

const metrics = [
  { key: "backlog", label: "Queue backlog", unit: "message" },
  { key: "deadLetters", label: "Dead letters", unit: "message" },
  { key: "pendingRpc", label: "Pending RPCs", unit: "request" },
  { key: "sessions", label: "Active sessions", unit: "session" },
] as const;

type Metric = (typeof metrics)[number];
const Trend = createPlot<{ time: Date; count: number }>();
const clock = new Intl.DateTimeFormat(undefined, { timeStyle: "medium" });

function signedChange(change: number) {
  return change === 0 ? "" : `${change > 0 ? "+" : ""}${formatNumber(change)}`;
}

function TrendPlot({
  samples,
  selected,
}: {
  readonly samples: readonly HealthSample[];
  readonly selected: () => Metric;
}) {
  const metric = selected();
  const rows = samples.map((sample) => ({
    time: new Date(sample.time),
    count: sample[metric.key],
  }));
  const counts = rows.map((row) => row.count);
  const maximum = Math.max(...counts);
  const movement = signedChange(lastOf(counts) - counts[0]) || "No net change";
  const hasDeadLetters = metric.key === "deadLetters" && maximum > 0;

  return (
    <Trend.Root
      class={hasDeadLetters ? "snapshot-chart dead-letter-trend" : "snapshot-chart"}
      data={rows}
      rowKey={({ time }) => time.getTime()}
      label={`${metric.label} over time`}
      height={200}
      summary={`${movement} since ${clock.format(rows[0].time)} · Peak ${formatNumber(maximum)}`}
    >
      <Trend.Scale channel="x" type="time" />
      <Trend.Scale channel="y" domain={[0, Math.max(maximum, 1)]} nice />
      <Trend.Axis axis="x" tickCount={4} />
      <Trend.Axis axis="y" tickCount={Math.min(4, Math.max(maximum, 1))} grid />
      <Trend.Area x="time" y="count" opacity={0.12} />
      <Trend.Line x="time" y="count" strokeWidth={2.5} />
      <Trend.Point x="time" y="count" r={3} />
      <Trend.Crosshair axes="x" />
      <Trend.Tooltip
        mode="x"
        channels={["time", "count"]}
        format={({ time, count }) =>
          `${clock.format(time instanceof Date ? time : Number(time))} · ${formatCount(Number(count), metric.unit)}`
        }
      />
    </Trend.Root>
  );
}

export default function HealthTrends({
  family,
  system,
}: DeepReadonly<{
  readonly family: string;
  readonly system: SystemOverview;
}>) {
  const history = state<readonly HealthSample[]>([]);
  const selected = state<Metric>(metrics[0]);
  const isSelected = selector(selected);
  watch([() => family, () => system.fetchedAt], () => {
    history.set((previous) =>
      recordHealth(previous, family, system, appConfig.dashboardPollIntervalMs),
    );
  });

  const samples = history();
  const latest = lastOf(samples);
  if (samples.length === 0 || latest.family !== family) return null;
  const readings = metrics.map((metric) => ({
    metric,
    count: latest[metric.key],
    change: signedChange(latest[metric.key] - samples[0][metric.key]),
  }));

  return (
    <section class="domain-section overview-trends" aria-label="Health trends">
      <div class="domain-section-header">
        <div>
          <h2>Health trends</h2>
          <p>
            Route family counts may be partial. Last reading at{" "}
            <time dateTime={new Date(latest.time).toISOString()}>{clock.format(latest.time)}</time>.
            {samples.length > 1 ? ` Changes since ${clock.format(samples[0].time)}.` : null}
          </p>
        </div>
        <span>{formatCount(samples.length, "snapshot")}</span>
      </div>
      <div class="overview-trend-options" role="group" aria-label="Trend metric">
        <For each={readings} by={(reading) => reading.metric.key}>
          {({ metric, count, change }) => (
            <Button
              class="overview-trend-option"
              variant="outline"
              data-attention={metric.key === "deadLetters" && count > 0 ? "true" : undefined}
              aria-pressed={isSelected(metric)}
              onPress={() => {
                selected.set(metric);
              }}
            >
              <span>{metric.label}</span>
              <span class="overview-trend-value">
                <strong>{formatNumber(count)}</strong> {change}
              </span>
            </Button>
          )}
        </For>
      </div>
      {samples.length > 1 ? (
        <TrendPlot samples={samples} selected={selected} />
      ) : (
        <p class="overview-trend-waiting">The next refresh will start the trend line.</p>
      )}
    </section>
  );
}
