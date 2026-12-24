import { currentRoute, navigate } from "@askrjs/askr/router";
import { Block, Button } from "@askrjs/themes/components";
import { Form, Input, Label } from "@askrjs/ui";
import type { StreamInventoryEntry } from "@/adapters";
import DomainDrilldownTable, {
  type DomainDrilldownMetricColumn,
} from "@/components/shared/domain-drilldown-table";
import DomainHeader from "@/components/shared/domain-header";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import InventorySearch, { SEARCH_CURSOR_QUERY_PARAM } from "@/components/shared/inventory-search";
import {
  ROUTE_SEARCH_QUERY_PARAM,
  setRouteSearchQuery,
} from "@/components/shared/domain-resource-inventory-table";
import { queryHeaderStatus } from "@/components/shared/query-header-status";
import { QueryErrorState, QueryLoadingState } from "@/components/shared/query-state";
import { createStreamInventoryQuery } from "@/features/stream/stream-query";
import { formatBytes, formatNumber } from "@/shared/format";
import { domainScopeHref, formatFitzRoute } from "@/shared/navigation/domains";
import { routeNames } from "@/shared/navigation/route-names";
import { hasText } from "@/shared/present";
import { formFields } from "@/shared/form-events";

const metrics: readonly DomainDrilldownMetricColumn<StreamInventoryEntry>[] = [
  {
    id: "committed",
    header: "Committed",
    width: "18%",
    cell: (row) => formatNumber(row.committed_event_count ?? 0),
    sortValue: (row) => row.committed_event_count,
  },
  {
    id: "subscriptions",
    header: "Live subscriptions",
    width: "18%",
    cell: (row) =>
      row.subscriptions_active === undefined ? "--" : formatNumber(row.subscriptions_active),
    sortValue: (row) => row.subscriptions_active,
  },
  {
    id: "sessions",
    header: "Append sessions",
    priority: "secondary",
    width: "18%",
    cell: (row) => (row.sessions_active === undefined ? "--" : formatNumber(row.sessions_active)),
    sortValue: (row) => row.sessions_active,
  },
  {
    id: "storage",
    header: "Storage",
    width: "18%",
    cell: (row) => formatBytes(row.size_bytes ?? 0),
    sortValue: (row) => row.size_bytes,
  },
];

function renderOpenStream(onSubmit: (event: Readonly<Event>) => void) {
  return (
    <Form onSubmit={onSubmit}>
      <Block direction="row" align="end" gap="sm" wrap={true}>
        <Block direction="column" gap="xs">
          <Label for="stream-resource-name">Exact stream name</Label>
          <Input id="stream-resource-name" name="resource" required={true} />
        </Block>
        <Button type="submit" variant="outline">
          Open stream
        </Button>
      </Block>
    </Form>
  );
}

function renderPager(
  hasPrevious: boolean,
  nextAfter: string | null | undefined,
  onOpen: (cursor?: string) => void,
) {
  return (
    <Block direction="row" gap="sm">
      {hasPrevious ? (
        <Button
          variant="outline"
          onPress={() => {
            onOpen();
          }}
        >
          First page
        </Button>
      ) : null}
      {hasText(nextAfter) ? (
        <Button
          variant="outline"
          onPress={() => {
            onOpen(nextAfter ?? undefined);
          }}
        >
          Next page
        </Button>
      ) : null}
    </Block>
  );
}

export default function StreamPage() {
  const route = currentRoute();
  const { realm, area } = routeNames(route);
  const afterParam = route.query.get("after");
  const after = hasText(afterParam) ? afterParam : undefined;
  const inventory = createStreamInventoryQuery({ after, area, realm });
  const page = inventory.data;
  const title = area ? "Resource inventory" : realm ? "Areas" : "Realms";

  function rowScope({ name }: Readonly<StreamInventoryEntry>) {
    if (area) return { realm, area, resource: name };
    if (realm) return { realm, area: name };
    return { realm: name };
  }

  const rowHref = (entry: Readonly<StreamInventoryEntry>) =>
    domainScopeHref("stream", rowScope(entry));

  function openPage(cursor?: string) {
    const href = domainScopeHref("stream", { realm, area });
    navigate(hasText(cursor) ? `${href}?${new URLSearchParams({ after: cursor })}` : href);
  }

  const searchCursor = route.query.get(SEARCH_CURSOR_QUERY_PARAM) ?? undefined;
  const serverSearch = (text: string) => (
    <InventorySearch area={area} cursor={searchCursor} domain="stream" realm={realm} text={text} />
  );

  function openResource(event: Readonly<Event>) {
    event.preventDefault();
    const resource = formFields(event).get("resource");
    if (typeof resource === "string" && resource.length > 0 && !/[/*]/u.test(resource)) {
      navigate(domainScopeHref("stream", { realm, area, resource }));
    }
  }

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow={area ? "Stream area" : realm ? "Stream realm" : "Durable history"}
          title={area ?? realm ?? "Stream inventory"}
          status={queryHeaderStatus(
            inventory,
            realm ? {} : { label: "Consumer health unavailable", tone: "info" },
          )}
          primaryAction={{
            busy: inventory.refreshing,
            disabled: inventory.refreshing,
            label: "Refresh stream",
            onPress: () => void inventory.refresh(),
          }}
        />
        {!page && inventory.loading ? (
          <QueryLoadingState layout="inventory" description="Loading stream inventory..." />
        ) : null}
        {inventory.error ? (
          <QueryErrorState
            title="Unable to load stream inventory"
            error={inventory.error}
            onRetry={() => void inventory.refresh()}
          />
        ) : null}
        {page ? (
          <>
            {area ? renderOpenStream(openResource) : null}
            <DomainDrilldownTable<StreamInventoryEntry>
              id="stream-inventory"
              title={title}
              emptyDescription={
                hasText(page.next_after)
                  ? "No committed streams on this page."
                  : "No stream resources are currently visible."
              }
              metricColumns={area ? metrics : []}
              onRowOpen={(entry) => {
                navigate(rowHref(entry));
              }}
              onSearchChange={(value) => {
                setRouteSearchQuery(ROUTE_SEARCH_QUERY_PARAM, value);
              }}
              primaryHeader="Route"
              primaryText={(entry) => formatFitzRoute("stream", rowScope(entry))}
              rowHref={rowHref}
              rowKey={(entry) => entry.name}
              rows={page.entries}
              searchLabel={`Search ${title.toLowerCase()}`}
              searchText={(entry) => formatFitzRoute("stream", rowScope(entry))}
              searchValue={route.query.get(ROUTE_SEARCH_QUERY_PARAM) ?? ""}
              serverSearch={serverSearch}
            />
            {renderPager(hasText(after), page.next_after, openPage)}
          </>
        ) : null}
      </Block>
    </DomainPageFrame>
  );
}
