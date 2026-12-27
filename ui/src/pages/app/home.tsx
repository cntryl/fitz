import { For, Show } from "@askrjs/askr/control";
import { Link } from "@askrjs/askr/router";
import { ArrowUpRightIcon, CheckCircle2Icon, CircleAlertIcon } from "@askrjs/lucide";
import { Alert, Badge, Block } from "@askrjs/themes/components";
import DomainHeader from "@/components/shared/domain-header";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import { QueryErrorState, QueryLoadingState } from "@/components/shared/query-state";
import {
  buildOverviewStatus,
  type OverviewStatus,
  type OverviewTone,
} from "@/features/overview/overview-status";
import { createCurrentSessionQuery } from "@/features/session/session-query";
import HealthTrends from "@/features/overview/health-trends";
import DomainActivity from "@/features/overview/domain-activity";
import { createActivityQuery } from "@/features/overview/activity-query";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";
import { createSystemOverviewQuery } from "@/features/system/system-query";
import { createMessagingTopologyQuery } from "@/features/topology/topology-query";
import { formatUnknownError } from "@/shared/errors/format";
import { formatRelativeTime, formatTimestamp } from "@/shared/format";
import { hasText, isPresent } from "@/shared/present";
import { renderUnansweredNote } from "@/components/shared/unanswered-note";

function toneVariant(tone: OverviewTone) {
  if (tone === "danger") return "danger";
  if (tone === "warning") return "warning";
  if (tone === "success") return "success";
  return "info";
}

function OverviewStatusBand({ overview }: { readonly overview: OverviewStatus }) {
  const Icon = overview.overall.tone === "success" ? CheckCircle2Icon : CircleAlertIcon;

  return (
    <section class={`overview-status-band overview-status-band-${overview.overall.tone}`}>
      <div class="overview-status-icon">
        <Icon size={22} />
      </div>
      <div class="overview-status-copy">
        <p class="domain-header-kicker">Current status</p>
        <h2>{overview.overall.title}</h2>
        <p>{overview.overall.description}</p>
        {hasText(overview.generatedAt) ? (
          <p class="overview-status-updated">
            Snapshot generated{" "}
            <time dateTime={overview.generatedAt} title={formatTimestamp(overview.generatedAt)}>
              {formatRelativeTime(overview.generatedAt)}
            </time>
          </p>
        ) : null}
      </div>
      <Badge variant={toneVariant(overview.overall.tone)}>{overview.overall.label}</Badge>
    </section>
  );
}

function OverviewIssues({ overview }: { readonly overview: OverviewStatus }) {
  return (
    <section class="domain-section overview-issues-section" aria-label="Actionable issues">
      <div class="domain-section-header">
        <div>
          <h2>Issues</h2>
          <p>Actionable signals only. Benign counters and informational diagnostics stay out.</p>
        </div>
        <span>{overview.issues.length} active</span>
      </div>

      <Show when={overview.issues.length === 0}>
        <div class="overview-empty-state">
          {overview.complete ? <CheckCircle2Icon size={18} /> : <CircleAlertIcon size={18} />}
          <div>
            <strong>{overview.complete ? "No active issues" : "Issue status incomplete"}</strong>
            <p>
              {overview.complete
                ? "Use the Domains navigation to inspect normal activity or resource detail."
                : "Load both topology and system counters before treating the selected Route Family as healthy."}
            </p>
          </div>
        </div>
      </Show>
      <Show when={overview.issues.length > 0}>
        <ol class="overview-issue-list">
          <For each={overview.issues} by={(issue) => issue.id}>
            {(issue) => (
              <li class={`overview-issue-item overview-issue-item-${issue.tone}`}>
                <div class="overview-issue-main">
                  <div class="overview-issue-heading">
                    <strong>{issue.title}</strong>
                    <Badge variant={toneVariant(issue.tone)}>{issue.severity}</Badge>
                  </div>
                  <p>{issue.description}</p>
                  <span>{issue.scope}</span>
                </div>
                <Link href={issue.href} class="overview-action-link">
                  <span>{issue.action}</span>
                  <ArrowUpRightIcon size={13} />
                </Link>
              </li>
            )}
          </For>
        </ol>
      </Show>
    </section>
  );
}

function BrokerVitals({ overview }: { readonly overview: OverviewStatus }) {
  return (
    <section class="domain-section" aria-label="Broker vitals">
      <div class="domain-section-header">
        <div>
          <h2>Broker vitals</h2>
          <p>The few broker-wide numbers that help frame the issue list.</p>
        </div>
      </div>

      <dl class="overview-vitals-grid">
        <For each={overview.vitals} by={(vital) => vital.label}>
          {(vital) => (
            <div>
              <dt>{vital.label}</dt>
              <dd>{vital.value}</dd>
              {hasText(vital.caption) ? <small>{vital.caption}</small> : null}
            </div>
          )}
        </For>
      </dl>
    </section>
  );
}

function overviewFreshness({
  refreshing,
  stale,
  sourceUnavailable,
  hasOperationalData,
}: {
  readonly refreshing: boolean;
  readonly stale: boolean;
  readonly sourceUnavailable: boolean;
  readonly hasOperationalData: boolean;
}) {
  if (refreshing) return "Refreshing";
  // A failed read also counts as stale, so what is missing has to be asked for first.
  if (sourceUnavailable) return hasOperationalData ? "Partial" : "Unavailable";
  if (stale) return "Stale";
  return hasOperationalData ? "Live" : "Loading";
}

function OverviewContent() {
  const family = currentRouteFamilySegment();
  const topologyQuery = createMessagingTopologyQuery(family);
  const systemQuery = createSystemOverviewQuery(family);
  const activityQuery = createActivityQuery(family);
  const refreshing = topologyQuery.refreshing || systemQuery.refreshing || activityQuery.refreshing;
  const topology = topologyQuery.data;
  const system = systemQuery.data;
  const overview = buildOverviewStatus({ system, topology });
  const hasOperationalData = isPresent(topology) || isPresent(system);
  const sourceUnavailable =
    (!topology && isPresent(topologyQuery.error)) || (!system && isPresent(systemQuery.error));
  const refreshState = overviewFreshness({
    refreshing: topologyQuery.refreshing || systemQuery.refreshing,
    stale: topologyQuery.stale || systemQuery.stale,
    sourceUnavailable,
    hasOperationalData,
  });
  const operationalLoading = !topology && !system && (topologyQuery.loading || systemQuery.loading);
  const operationalFailure =
    !topology && !system && isPresent(topologyQuery.error) && isPresent(systemQuery.error);

  return (
    <Block direction="column" gap="sm">
      <DomainHeader
        eyebrow="Operator overview"
        title="Fitz status"
        description="Actionable health across the selected Route Family."
        primaryAction={{
          busy: refreshing,
          disabled: refreshing,
          label: "Refresh overview",
          onPress: () => {
            void topologyQuery.refresh();
            void systemQuery.refresh();
            void activityQuery.refresh();
          },
        }}
        status={
          // Health lives in the status band below; the badge flags abnormal freshness only.
          refreshState === "Live"
            ? undefined
            : {
                label: refreshState,
                tone:
                  refreshState === "Refreshing" || refreshState === "Loading" ? "info" : "warning",
              }
        }
      />

      <Show when={operationalLoading}>
        <QueryLoadingState layout="overview" description="Loading overview status signals..." />
      </Show>

      <Show when={operationalFailure}>
        <QueryErrorState
          title="Unable to load overview"
          error={topologyQuery.error ?? systemQuery.error}
          onRetry={() => {
            void topologyQuery.refresh();
            void systemQuery.refresh();
          }}
        />
      </Show>

      <Show when={!operationalLoading && !operationalFailure}>
        <Show when={topologyQuery.error && !topology}>
          <Alert
            variant="warning"
            title="Topology signals unavailable"
            description={formatUnknownError(topologyQuery.error)}
          />
        </Show>
        <Show when={systemQuery.error && !system}>
          <Alert
            variant="warning"
            title="System counters unavailable"
            description={formatUnknownError(systemQuery.error)}
          />
        </Show>

        {renderUnansweredNote(topology?.unanswered, system?.unanswered)}
        <OverviewStatusBand overview={overview} />
      </Show>
      <DomainActivity family={family} query={activityQuery} overview={overview} />
      <Show when={!operationalLoading && !operationalFailure}>
        <OverviewIssues overview={overview} />
        {system ? <HealthTrends family={family} system={system} /> : null}
        <BrokerVitals overview={overview} />
      </Show>
    </Block>
  );
}

export default function Home() {
  const session = createCurrentSessionQuery();
  return (
    <DomainPageFrame>
      <Show when={session.loading}>
        <QueryLoadingState layout="overview" description="Loading admin dashboard..." />
      </Show>
      <Show when={session.error && !session.data}>
        <QueryErrorState error={session.error} onRetry={() => void session.refresh()} />
      </Show>
      <Show when={Boolean(session.data)}>
        <OverviewContent />
      </Show>
    </DomainPageFrame>
  );
}
