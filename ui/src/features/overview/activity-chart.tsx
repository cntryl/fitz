import { createPlot } from "@askrjs/charts";
import { formatNumber } from "@/shared/format";
import type { ActivityRow } from "./activity-model";

interface Reading {
  readonly interval: string;
  readonly measure: string;
  readonly count: number;
}

const Plot = createPlot<Reading>();
const minute = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit" });

export default function ActivityChart({
  title,
  asOf,
  row,
}: {
  readonly title: string;
  readonly asOf: string;
  readonly row: ActivityRow;
}) {
  const end = Date.parse(asOf);
  const intervals = row.buckets.map((_, index) => minute.format(end - (5 - index) * 300_000));
  const readings = row.buckets.flatMap((pair, index) =>
    pair
      ? [
          { interval: intervals[index], measure: row.labels[0], count: pair[0] },
          { interval: intervals[index], measure: row.labels[1], count: pair[1] },
        ]
      : [],
  );
  const peak = Math.max(0, ...readings.map(({ count }) => count));
  const maximum = Math.max(1, peak);
  const missing = intervals.filter((_, index) => row.buckets[index] === null);
  const summary =
    missing.length > 0
      ? `Missing intervals ending at ${missing.join(", ")}.`
      : `Peak ${formatNumber(peak)} ${row.unit}.`;

  return (
    <Plot.Root
      class="activity-chart"
      data={readings}
      rowKey={({ interval, measure }) => `${interval}-${measure}`}
      label={`${title} activity`}
      title={`${title} · Last 30 minutes`}
      headingLevel={3}
      description={`Each pair shows ${row.unit} in the five minutes ending at the indicated time.`}
      summary={summary}
      height={200}
    >
      <Plot.Scale channel="x" type="band" domain={intervals} paddingInner={0.25} />
      <Plot.Scale channel="y" domain={[0, maximum]} nice />
      <Plot.Scale channel="color" type="ordinal-color" domain={row.labels} />
      <Plot.Bar x="interval" y="count" group="measure" />
      <Plot.Axis axis="x" />
      <Plot.Axis axis="y" tickCount={Math.min(4, maximum)} grid />
      <Plot.Legend />
      <Plot.Tooltip
        channels={["interval", "measure", "count"]}
        format={({ interval, measure, count }) =>
          `${String(interval)} · ${String(measure)} ${formatNumber(Number(count))}`
        }
      />
    </Plot.Root>
  );
}
