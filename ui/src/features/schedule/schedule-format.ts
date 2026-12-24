import { formatRelativeTime, formatTimestamp } from "@/shared/format";
import { hasText } from "@/shared/present";

export function formatScheduleTimestamp(value?: string | null) {
  return hasText(value) ? formatTimestamp(value) : "--";
}

export function formatScheduleTiming(value?: string | null, reference = Date.now()) {
  if (!hasText(value)) return "No next run scheduled";

  const timestamp = new Date(value).getTime();
  if (Number.isNaN(timestamp)) return value;

  const relative = formatRelativeTime(value, reference);
  return timestamp >= reference ? `Next run ${relative}` : `Scheduled run was ${relative}`;
}

export function scheduleTimingMetric(value?: string | null) {
  if (!hasText(value)) {
    return {
      label: "Next run",
      value: "No next run scheduled",
    };
  }

  const timestamp = new Date(value).getTime();
  if (Number.isNaN(timestamp)) {
    return {
      label: "Scheduled value",
      value,
    };
  }

  return {
    caption: formatScheduleTiming(value),
    label: timestamp >= Date.now() ? "Next run" : "Scheduled run",
    value: formatTimestamp(value),
  };
}
