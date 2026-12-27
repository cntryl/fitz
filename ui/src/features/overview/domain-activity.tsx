import { state } from "@askrjs/askr";
import { For } from "@askrjs/askr/control";
import type { Query } from "@askrjs/askr/data";
import { watch } from "@askrjs/askr/resources";
import { Link } from "@askrjs/askr/router";
import { Button } from "@askrjs/themes/components";
import { formatNumber, formatTimestamp } from "@/shared/format";
import { domainHref, domainTitleForSegment, type DomainSegment } from "@/shared/navigation/domains";
import type { DeepReadonly } from "@/shared/types";
import ActivityChart from "./activity-chart";
import { windowTotals, windows, type ActivityReport, type ActivityWindow } from "./activity-model";
import type { OverviewStatus } from "./overview-status";

const domains = ["stream", "queue", "rpc", "kv", "notice", "lease", "schedule"] as const;
const coverageLabels = {
  complete: "",
  interrupted: "Incomplete history",
  unavailable: "Unavailable",
  warming_up: "Collecting history",
};

function HealthLink({
  domain,
  family,
  overview,
}: {
  readonly domain: DomainSegment;
  readonly family: string;
  readonly overview: OverviewStatus;
}) {
  const issue = overview.issues.find((item) => item.domain === domain);
  return (
    <Link
      class="activity-health"
      data-tone={issue?.tone}
      href={issue?.href ?? domainHref(domain, family)}
      aria-label={
        issue ? `${issue.severity} · ${issue.title}` : `Open ${domainTitleForSegment(domain)}`
      }
    >
      {issue?.title ?? (overview.complete ? "No active issues" : "Unknown")}
    </Link>
  );
}

function WindowSelector({
  current,
  onChange,
}: {
  readonly current: ActivityWindow;
  readonly onChange: (minutes: ActivityWindow) => void;
}) {
  return (
    <div class="activity-window" role="group" aria-label="Activity window">
      <For each={windows} by={(minutes) => minutes}>
        {(minutes) => (
          <Button
            variant="outline"
            aria-pressed={current === minutes}
            onPress={() => {
              onChange(minutes);
            }}
          >
            {minutes} min
          </Button>
        )}
      </For>
    </div>
  );
}

function ActivityTable({
  family,
  report,
  overview,
}: {
  readonly family: string;
  readonly report: DeepReadonly<ActivityReport>;
  readonly overview: OverviewStatus;
}) {
  const selected = state<DomainSegment>("stream");
  const window = state<ActivityWindow>(5);
  watch([() => family], () => {
    selected.set("stream");
    window.set(5);
  });
  const rows = domains.map((domain) => ({
    domain,
    row: report.rows[domain],
    totals: windows.map((minutes) => ({
      minutes,
      counts: windowTotals(report.rows[domain], minutes),
    })),
  }));
  const selectedRow = report.rows[selected()];
  return (
    <>
      <WindowSelector
        current={window()}
        onChange={(minutes) => {
          window.set(minutes);
        }}
      />
      <table class="activity-table" aria-label="Activity by domain">
        <thead>
          <tr>
            <th scope="col">Domain</th>
            <th scope="col">Measure</th>
            <For each={windows} by={(minutes) => minutes}>
              {(minutes) => (
                <th scope="col" data-current={window() === minutes ? "yes" : "no"}>
                  Last {minutes} min
                </th>
              )}
            </For>
            <th scope="col">Health now</th>
          </tr>
        </thead>
        <tbody>
          <For each={rows} by={({ domain }) => domain}>
            {({ domain, row, totals }) => (
              <tr data-selected={selected() === domain ? "yes" : "no"}>
                <th scope="row">
                  <Button
                    variant="ghost"
                    aria-pressed={selected() === domain}
                    onPress={() => {
                      selected.set(domain);
                    }}
                  >
                    {domainTitleForSegment(domain)}
                  </Button>
                </th>
                <td class="activity-pair">
                  <span>{row.labels[0]}</span>
                  <span>{row.labels[1]}</span>
                </td>
                <For each={totals} by={(item) => item.minutes}>
                  {({ minutes, counts }) => (
                    <td class="activity-pair" data-current={window() === minutes ? "yes" : "no"}>
                      {counts ? (
                        <>
                          <span>{formatNumber(counts[0])}</span>
                          <span>{formatNumber(counts[1])}</span>
                        </>
                      ) : (
                        <span class="activity-missing" title={coverageLabels[row.coverage]}>
                          <span aria-hidden="true">—</span>
                          <span class="activity-coverage">{coverageLabels[row.coverage]}</span>
                        </span>
                      )}
                    </td>
                  )}
                </For>
                <td>
                  <HealthLink domain={domain} family={family} overview={overview} />
                </td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
      <SelectedActivity family={family} domain={selected()} row={selectedRow} asOf={report.asOf} />
    </>
  );
}

function SelectedActivity({
  family,
  domain,
  row,
  asOf,
}: {
  readonly family: string;
  readonly domain: DomainSegment;
  readonly row: ActivityReport["rows"][DomainSegment];
  readonly asOf: string;
}) {
  const title = domainTitleForSegment(domain);
  return (
    <>
      <Link class="overview-action-link" href={domainHref(domain, family)}>
        Open {title}
      </Link>
      {row.buckets.some((pair) => pair !== null) ? (
        <ActivityChart title={title} row={row} asOf={asOf} />
      ) : (
        <p class="domain-muted">{coverageLabels[row.coverage]}</p>
      )}
    </>
  );
}

export default function DomainActivity({
  family,
  query,
  overview,
}: DeepReadonly<{
  readonly family: string;
  readonly query: Query<ActivityReport>;
  readonly overview: OverviewStatus;
}>) {
  const report = query.data?.family === Number(family) ? query.data : null;
  return (
    <section class="domain-section domain-activity" aria-label="Domain activity">
      <div class="domain-section-header">
        <div>
          <h2>Domain activity</h2>
          {report ? (
            <p>
              Route Family {family} · Through{" "}
              <time dateTime={report.asOf}>{formatTimestamp(report.asOf)}</time>
            </p>
          ) : null}
        </div>
        {query.error ? (
          <Button variant="outline" onPress={() => void query.refresh()}>
            Retry activity
          </Button>
        ) : null}
      </div>
      {query.error ? (
        <p role="status">{report ? "Activity is stale" : "Activity unavailable"}</p>
      ) : null}
      {report ? (
        <ActivityTable family={family} report={report} overview={overview} />
      ) : query.loading ? (
        <p role="status">Loading activity…</p>
      ) : null}
    </section>
  );
}
