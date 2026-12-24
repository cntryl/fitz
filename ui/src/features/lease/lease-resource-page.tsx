import { currentRoute } from "@askrjs/askr/router";
import { state } from "@askrjs/askr";
import { Show } from "@askrjs/askr/control";
import { documentVisible, timer } from "@askrjs/askr/resources";
import { Badge, Block } from "@askrjs/themes/components";
import DataTable, { type DataTableColumn } from "@/components/shared/data-table";
import DomainDataSection from "@/components/shared/domain-data-section";
import DomainHeader from "@/components/shared/domain-header";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import { queryHeaderStatus } from "@/components/shared/query-header-status";
import {
  QueryEmptyState,
  QueryErrorState,
  QueryLoadingState,
  QueryRefreshingState,
} from "@/components/shared/query-state";
import TitledCell from "@/components/shared/titled-cell";
import { formatDurationSeconds, formatNumber, formatTimestamp } from "@/shared/format";
import { createLeaseResourceRowsQuery } from "@/features/lease/lease-query";
import { deriveLeaseRemainingLifetime } from "@/features/lease/lease-mappers";
import type {
  LeaseOwnershipRowState,
  LeaseOwnershipSearchRow,
} from "@/features/lease/lease-models";
import { routeNames } from "@/shared/navigation/route-names";
import { hasText } from "@/shared/present";

function parseLimit(value: string | null) {
  if (!hasText(value)) {
    return 50;
  }

  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    return 50;
  }

  return Math.min(Math.floor(parsed), 250);
}

function formatOwner(row: LeaseOwnershipSearchRow) {
  if (hasText(row.ownerId) && hasText(row.ownerSessionId)) {
    return `${row.ownerId} (session ${row.ownerSessionId})`;
  }

  return row.ownerSessionId ?? row.ownerId ?? "--";
}

function formatState(state: LeaseOwnershipRowState) {
  switch (state) {
    case "owned":
      return "Owned";
    case "owned_with_waiters":
      return "Owned with waiters";
    case "waiting":
      return "Waiting";
  }
}

function formatTokenDetail(row: LeaseOwnershipSearchRow) {
  return `${row.state === "waiting" ? "Queued token" : "Fencing token"} ${row.queuedToken ?? "--"}`;
}

function formatStateDetail(row: LeaseOwnershipSearchRow) {
  const age = `age ${row.ageSeconds === null ? "--" : formatDurationSeconds(row.ageSeconds)}`;

  return row.state === "waiting" ? age : `${formatNumber(row.pendingWaiters)} waiters · ${age}`;
}

function LeaseOwnershipTable(props: { limit: number; rows: LeaseOwnershipSearchRow[] }) {
  const now = state(Date.now());
  timer(
    1000,
    () => {
      now.set(Date.now());
    },
    { when: documentVisible() },
  );

  // Detail folds under each value so the table fits every width without scrolling.
  const columns: readonly DataTableColumn<LeaseOwnershipSearchRow>[] = [
    {
      id: "session",
      header: "Owner / waiting session",
      width: "45%",
      cellComponent: ({ row }) => (
        <TitledCell title={formatOwner(row)} subtitle={formatTokenDetail(row)}>
          {formatOwner(row)}
        </TitledCell>
      ),
    },
    {
      id: "state",
      header: "State",
      width: "27%",
      cellComponent: ({ row }) => (
        <TitledCell subtitle={formatStateDetail(row)}>{formatState(row.state)}</TitledCell>
      ),
    },
    {
      id: "remaining-ttl",
      header: "Remaining TTL",
      width: "28%",
      cellComponent: ({ row }) => (
        <TitledCell
          subtitle={
            hasText(row.expiresAt) ? `Expires ${formatTimestamp(row.expiresAt)}` : "No expiry"
          }
        >
          <span class="lease-remaining-ttl" data-field="remaining-ttl">
            {() =>
              hasText(row.expiresAt)
                ? deriveLeaseRemainingLifetime(row.expiresAt, now()).label
                : "--"
            }
          </span>
        </TitledCell>
      ),
    },
  ];

  return (
    <DomainDataSection
      id="lease-ownership-rows"
      title="Owners and waiters"
      actions={
        props.rows.length >= props.limit ? (
          <Badge variant="warning">Observation sample reached {props.limit}</Badge>
        ) : undefined
      }
    >
      <DataTable<LeaseOwnershipSearchRow>
        ariaLabel="Owners and waiters"
        class="domain-resource-data-table"
        columns={columns}
        getKey={(row) =>
          `${row.ownerSessionId}-${row.ownerId ?? "none"}-${row.queuedToken ?? "none"}-${row.area}-${row.realm}-${row.resource}-${row.state}`
        }
        rows={props.rows}
      />
    </DomainDataSection>
  );
}

export default function LeaseResourcePage() {
  const route = currentRoute();
  const { realm, area, resource } = routeNames(route);

  const limit = parseLimit(route.query.get("limit"));
  const hasScope = Boolean(realm && area && resource);
  const rowsQuery = createLeaseResourceRowsQuery({
    area,
    limit,
    realm,
    resource,
  });

  const rowsData = rowsQuery.data;
  const rows = rowsData?.items ?? [];
  const waiters = rows.reduce((sum, row) => sum + row.pendingWaiters, 0);

  return (
    <Show when={hasScope}>
      <DomainPageFrame>
        <Block direction="column" gap="sm">
          <DomainHeader
            compact={true}
            eyebrow="Lease ownership"
            title={resource}
            primaryAction={{
              busy: rowsQuery.refreshing,
              disabled: rowsQuery.refreshing,
              label: "Refresh ownership rows",
              onPress: () => void rowsQuery.refresh(),
            }}
            status={queryHeaderStatus(
              rowsQuery,
              waiters > 0 ? { label: "Waiters present", tone: "warning" } : {},
            )}
          />
          <Show when={!rowsData && rowsQuery.loading}>
            <QueryLoadingState description="Loading lease ownership rows..." />
          </Show>
          <Show when={rowsQuery.error}>
            <QueryErrorState
              title="Unable to load lease ownership rows"
              error={rowsQuery.error}
              onRetry={() => void rowsQuery.refresh()}
            />
          </Show>

          <Show when={rowsData && rows.length > 0}>
            <LeaseOwnershipTable rows={rows} limit={rowsData?.limit ?? limit} />
          </Show>

          <Show when={rowsData && rows.length === 0}>
            <QueryEmptyState description="No visible lease ownership rows at the current level." />
          </Show>

          <Show when={rowsQuery.refreshing}>
            <QueryRefreshingState description="Refreshing lease ownership rows..." />
          </Show>
        </Block>
      </DomainPageFrame>
    </Show>
  );
}
