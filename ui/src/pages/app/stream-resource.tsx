import { state } from "@askrjs/askr";
import { Show } from "@askrjs/askr/control";
import { currentRoute, navigate } from "@askrjs/askr/router";
import { Button, Block } from "@askrjs/themes/components";
import { Form, Input, Label } from "@askrjs/ui";
import RowsRequestPrompt from "@/components/shared/rows-request-prompt";
import { hasRowsRequest } from "@/shared/navigation/rows-request";
import DomainDataSection from "@/components/shared/domain-data-section";
import DomainHeader from "@/components/shared/domain-header";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import DomainFacts from "@/components/shared/domain-facts";
import { queryHeaderStatus } from "@/components/shared/query-header-status";
import { QueryErrorState, QueryLoadingState } from "@/components/shared/query-state";
import { createStreamResourceQuery } from "@/features/stream/stream-query";
import StreamRecordsSection, {
  DEFAULT_RECORDS_LIMIT,
  recordsHref,
  type StreamRecordsSectionProps,
} from "@/features/stream/stream-records-section";
import { formatBytes, formatNumber } from "@/shared/format";
import { routeNames } from "@/shared/navigation/route-names";
import { inputValue } from "@/shared/form-events";
import type { StreamResourceDetail } from "@/adapters";
import type { DeepReadonly } from "@/shared/types";

function parsePositiveInt(value: string | null, fallback: number) {
  const parsed = Number(value ?? fallback);
  return Number.isFinite(parsed) ? Math.max(0, Math.floor(parsed)) : fallback;
}

function RecordFilters({ scope, fromOffset, limit, discriminator }: StreamRecordsSectionProps) {
  const [fromOffsetDraft, setFromOffsetDraft] = state(fromOffset.toString());
  const [limitDraft, setLimitDraft] = state(limit.toString());
  const [discriminatorDraft, setDiscriminatorDraft] = state(discriminator);

  function applyFilters(event: Readonly<Event>) {
    event.preventDefault();
    navigate(
      recordsHref(scope, {
        discriminator: discriminatorDraft(),
        fromOffset: parsePositiveInt(fromOffsetDraft(), 0),
        limit: Math.min(parsePositiveInt(limitDraft(), DEFAULT_RECORDS_LIMIT), 200),
      }),
    );
  }

  return (
    <Form onSubmit={applyFilters}>
      <Block
        direction={{ base: "column", sm: "row" }}
        align={{ base: "stretch", sm: "end" }}
        gap="sm"
        wrap={true}
      >
        <Block direction="column" gap="xs" width={{ base: "full", sm: "auto" }}>
          <Label for="stream-from-offset">From offset</Label>
          <Input
            id="stream-from-offset"
            min={0}
            type="number"
            value={() => fromOffsetDraft()}
            onInput={(event: Readonly<Event>) => {
              setFromOffsetDraft(inputValue(event));
            }}
          />
        </Block>
        <Block direction="column" gap="xs" width={{ base: "full", sm: "auto" }}>
          <Label for="stream-discriminator">Discriminator</Label>
          <Input
            id="stream-discriminator"
            value={() => discriminatorDraft()}
            onInput={(event: Readonly<Event>) => {
              setDiscriminatorDraft(inputValue(event));
            }}
          />
        </Block>
        <Block direction="column" gap="xs" width={{ base: "full", sm: "auto" }}>
          <Label for="stream-limit">Limit</Label>
          <Input
            id="stream-limit"
            min={1}
            type="number"
            value={() => limitDraft()}
            onInput={(event: Readonly<Event>) => {
              setLimitDraft(inputValue(event));
            }}
          />
        </Block>
        <Button type="submit">Apply filters</Button>
      </Block>
    </Form>
  );
}

function renderStreamState(detail: DeepReadonly<StreamResourceDetail>) {
  return (
    <DomainFacts
      id="stream-current-state"
      title="Stream state"
      items={[
        {
          label: "Latest committed offset",
          value: formatNumber(detail.offset),
          title:
            "Latest committed offset available for replay; this does not report a subscriber cursor.",
        },
        {
          label: "Committed watermark",
          value: formatNumber(detail.watermark),
          title: "Durable committed boundary; this does not report subscriber progress.",
        },
        {
          label: "Storage",
          value: formatBytes(detail.size_bytes),
        },
        {
          label: "Live append sessions",
          value: formatNumber(detail.sessions_active),
        },
        {
          label: "Active subscriptions",
          value: formatNumber(detail.subscriptions_active),
        },
      ]}
    />
  );
}

export default function StreamResourcePage() {
  const route = currentRoute();
  const { area, realm, resource } = routeNames(route);
  const scope = { area, realm, resource };
  const fromOffset = parsePositiveInt(route.query.get("fromOffset"), 0);
  const limit = Math.min(parsePositiveInt(route.query.get("limit"), DEFAULT_RECORDS_LIMIT), 200);
  const discriminator = route.query.get("discriminator") ?? "";
  const recordsRequested = hasRowsRequest(route.query, ["fromOffset", "discriminator"]);
  const detailQuery = createStreamResourceQuery(scope);
  const detail = detailQuery.data;
  const headerStatus = queryHeaderStatus(detailQuery);

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow="Stream resource"
          title={scope.resource}
          description={`${scope.realm} / ${scope.area}`}
          primaryAction={{
            busy: detailQuery.refreshing,
            disabled: detailQuery.refreshing,
            label: "Refresh stream",
            onPress: () => void detailQuery.refresh(),
          }}
          status={headerStatus}
        />
        <Show when={detailQuery.loading && !detail}>
          <QueryLoadingState layout="facts" factCount={5} description="Loading stream state..." />
        </Show>
        <Show when={detailQuery.error && !detail}>
          <QueryErrorState
            title="Unable to load stream state"
            error={detailQuery.error}
            onRetry={() => void detailQuery.refresh()}
          />
        </Show>
        {detail ? renderStreamState(detail) : null}
        <DomainDataSection
          id="stream-record-filters"
          title="Record filters"
          description="Read committed records by from offset, optional discriminator, and limit."
        >
          <RecordFilters
            key={JSON.stringify([fromOffset, limit, discriminator])}
            scope={scope}
            fromOffset={fromOffset}
            limit={limit}
            discriminator={discriminator}
          />
        </DomainDataSection>
        <Show when={!recordsRequested}>
          <RowsRequestPrompt
            description="Committed records load only when requested."
            href={recordsHref(scope, { discriminator, fromOffset, limit })}
            label="Load records"
          />
        </Show>
        <Show when={recordsRequested}>
          <StreamRecordsSection
            discriminator={discriminator}
            fromOffset={fromOffset}
            limit={limit}
            scope={scope}
          />
        </Show>
      </Block>
    </DomainPageFrame>
  );
}
