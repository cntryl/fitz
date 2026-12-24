import { createPlot } from "@askrjs/charts";
import { formatCount, formatNumber } from "@/shared/format";

interface CountRow {
  readonly label: string;
  readonly count: number;
  readonly tone?: "warning" | "danger";
}

interface CountChartProps {
  readonly title: string;
  readonly description?: string;
  readonly headingLevel: 2 | 3;
  readonly unit: string;
  readonly rows: readonly CountRow[];
}

const Counts = createPlot<CountRow>();

export default function CountChart({
  title,
  description,
  headingLevel,
  unit,
  rows,
}: CountChartProps) {
  const maximum = Math.max(1, ...rows.map((row) => row.count));

  return (
    <Counts.Root
      class="snapshot-chart count-chart"
      label={title}
      title={title}
      headingLevel={headingLevel}
      description={description}
      data={rows}
      rowKey="label"
      height={Math.max(160, 44 * rows.length + 36)}
      summary={rows.map(({ label, count }) => `${label} ${formatNumber(count)}`).join(" · ")}
    >
      <Counts.Scale channel="x" domain={[0, maximum]} nice />
      <Counts.Scale channel="y" type="band" reverse paddingInner={0.45} />
      <Counts.Scale channel="color" type="ordinal-color" domain={["normal", "warning", "danger"]} />
      <Counts.Bar
        x="label"
        y="count"
        fill={(row) => row.tone ?? "normal"}
        orientation="horizontal"
        radius={4}
      />
      <Counts.Axis axis="x" grid tickCount={Math.min(4, maximum)} />
      <Counts.Axis axis="y" />
      <Counts.Tooltip
        channels={["label", "count"]}
        format={({ label, count }) => `${String(label)} · ${formatCount(Number(count), unit)}`}
      />
    </Counts.Root>
  );
}
