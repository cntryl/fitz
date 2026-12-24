import { state } from "@askrjs/askr";
import { Show } from "@askrjs/askr/control";
import { currentRoute, navigate } from "@askrjs/askr/router";
import { Form, Input, Label } from "@askrjs/ui";
import { Button, Block } from "@askrjs/themes/components";
import DomainHeader from "@/components/shared/domain-header";
import DomainFacts from "@/components/shared/domain-facts";
import RowsRequestPrompt from "@/components/shared/rows-request-prompt";
import { hasRowsRequest, revealSectionHref } from "@/shared/navigation/rows-request";
import DomainDataSection from "@/components/shared/domain-data-section";
import DomainPageFrame from "@/components/shared/domain-page-frame";
import {
  QueryEmptyState,
  QueryErrorState,
  QueryLoadingState,
} from "@/components/shared/query-state";
import type { KvKeyEncoding, KvResourceScope } from "@/features/kv/kv-models";
import {
  DEFAULT_ROWS_LIMIT,
  KvRowsSection,
  KvTransactionsSection,
  KvValueLookupResult,
  rowsHref,
} from "@/features/kv/kv-resource-sections";
import { createKvResourceDetailQuery } from "@/features/kv/kv-query";
import { formatBytes, formatNumber } from "@/shared/format";
import { currentRouteFamilySegment, domainResourceHref } from "@/shared/navigation/domains";
import { parseConcreteRouteFamilyId } from "@/shared/operator-scope";
import { routeNames } from "@/shared/navigation/route-names";
import { hasText } from "@/shared/present";
import { inputValue } from "@/shared/form-events";
import type { KvResourceDetail } from "@/features/kv/kv-models";
import type { DeepReadonly } from "@/shared/types";

function parseLimit(value: string | null) {
  if (!hasText(value)) return DEFAULT_ROWS_LIMIT;
  const parsed = Number(value);

  return Number.isFinite(parsed) && parsed > 0
    ? Math.min(Math.floor(parsed), 200)
    : DEFAULT_ROWS_LIMIT;
}

function RowFilters({
  scope,
  startsWith,
  limit,
  transactionsRequested,
}: {
  readonly scope: KvResourceScope;
  readonly startsWith: string;
  readonly limit: number;
  readonly transactionsRequested: boolean;
}) {
  const [startsWithDraft, setStartsWithDraft] = state(startsWith);
  const [limitDraft, setLimitDraft] = state(limit.toString());

  function applyFilters(event: Readonly<Event>) {
    event.preventDefault();
    const nextLimit = parseLimit(limitDraft());
    navigate(
      rowsHref(scope, {
        limit: nextLimit,
        startsWith: startsWithDraft(),
        transactions: transactionsRequested,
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
          <Label for="kv-starts-with">Key starts with</Label>
          <Input
            id="kv-starts-with"
            value={() => startsWithDraft()}
            onInput={(event: Readonly<Event>) => {
              setStartsWithDraft(inputValue(event));
            }}
          />
        </Block>
        <Block direction="column" gap="xs" width={{ base: "full", sm: "auto" }}>
          <Label for="kv-limit">Limit</Label>
          <Input
            id="kv-limit"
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

function renderResourceFacts(resourceDetail: Readonly<KvResourceDetail>) {
  return (
    <DomainFacts
      id="kv-resource-facts"
      title="Current state"
      items={[
        {
          label: resourceDetail.estimateComplete
            ? "Estimated records"
            : "Estimated records (incomplete)",
          value: resourceDetail.measurementsAvailable
            ? formatNumber(resourceDetail.estimatedRecordCount)
            : "--",
          title: resourceDetail.measurementsAvailable
            ? resourceDetail.estimateComplete
              ? "Current KV inventory estimate."
              : "KV inventory estimate is incomplete."
            : "KV inventory measurements are unavailable for this resource.",
        },
        {
          label: "Estimated storage",
          value: resourceDetail.measurementsAvailable
            ? formatBytes(resourceDetail.estimatedStorageBytes)
            : "--",
        },
        {
          label: "Active transactions",
          value: formatNumber(resourceDetail.transactionsActive),
        },
        {
          label: "Read p95",
          value: resourceDetail.measurementsAvailable
            ? `${resourceDetail.readLatencyP95Ms.toFixed(1)} ms`
            : "--",
          title:
            "Percentile from up to 256 retained resource samples; the sample is not time-based.",
        },
        {
          label: "Write p95",
          value: resourceDetail.measurementsAvailable
            ? `${resourceDetail.writeLatencyP95Ms.toFixed(1)} ms`
            : "--",
          title:
            "Percentile from up to 256 retained resource samples; the sample is not time-based.",
        },
      ]}
    />
  );
}

interface KeyLookupForm {
  readonly keyDraft: () => string;
  readonly setKeyDraft: (value: string) => void;
  readonly encoding: KvKeyEncoding;
  readonly setEncoding: (value: KvKeyEncoding) => void;
  readonly submit: (event: Readonly<Event>) => void;
  readonly hasRouteFamily: boolean;
}

function renderKeyLookup(form: KeyLookupForm) {
  return (
    <DomainDataSection
      id="kv-exact-key-lookup"
      title="Exact key lookup"
      description="Read the current committed value for one UTF-8 or base64-encoded key."
    >
      <Block borderTop borderBottom paddingY="sm">
        <Form onSubmit={form.submit}>
          <Block direction="column" gap="sm">
            <Block
              direction={{ base: "column", sm: "row" }}
              align={{ base: "stretch", sm: "end" }}
              gap="sm"
              wrap={true}
            >
              <Block direction="column" gap="xs" width={{ base: "full", sm: "auto" }}>
                <Label for="kv-exact-key">Key</Label>
                <Input
                  id="kv-exact-key"
                  required
                  value={form.keyDraft}
                  onInput={(event: Readonly<Event>) => {
                    form.setKeyDraft(inputValue(event));
                  }}
                />
              </Block>
              <div class="kv-encoding-controls" role="group" aria-label="Key encoding">
                <Button
                  type="button"
                  variant={form.encoding === "utf8" ? "secondary" : "outline"}
                  aria-pressed={form.encoding === "utf8"}
                  onPress={() => {
                    form.setEncoding("utf8");
                  }}
                >
                  UTF-8
                </Button>
                <Button
                  type="button"
                  variant={form.encoding === "base64" ? "secondary" : "outline"}
                  aria-pressed={form.encoding === "base64"}
                  onPress={() => {
                    form.setEncoding("base64");
                  }}
                >
                  Base64
                </Button>
              </div>
              <Button type="submit" disabled={!form.hasRouteFamily}>
                Look up key
              </Button>
            </Block>
          </Block>
        </Form>
      </Block>
    </DomainDataSection>
  );
}

interface CommittedRows {
  readonly scope: KvResourceScope;
  readonly query: ReturnType<typeof currentRoute>["query"];
  readonly concrete: boolean;
  readonly rowsRequested: boolean;
  readonly transactionsRequested: boolean;
  readonly activeTransactions: number;
  readonly filters: {
    readonly cursor: string | null;
    readonly cursorTrail: readonly string[];
    readonly limit: number;
    readonly startsWith: string;
  };
}

function renderCommittedRows({
  scope,
  query,
  concrete,
  rowsRequested,
  transactionsRequested,
  activeTransactions,
  filters: { cursor, cursorTrail, limit, startsWith },
}: DeepReadonly<CommittedRows>) {
  return (
    <>
      <Show when={!concrete}>
        <QueryEmptyState description="Select a concrete Route Family to browse committed KV rows." />
      </Show>

      <Show when={concrete && !rowsRequested}>
        <RowsRequestPrompt
          description="Committed rows load only when requested."
          href={rowsHref(scope, { limit, startsWith, transactions: transactionsRequested })}
          label="Load rows"
        />
      </Show>

      <Show when={concrete && rowsRequested}>
        <KvRowsSection
          cursor={cursor}
          cursorTrail={cursorTrail}
          limit={limit}
          scope={scope}
          startsWith={startsWith}
          transactions={transactionsRequested}
        />
      </Show>

      <Show when={concrete && activeTransactions > 0}>
        {transactionsRequested ? (
          <KvTransactionsSection scope={scope} />
        ) : (
          <RowsRequestPrompt
            description="Inspect transaction mode, age, and queued operations."
            href={revealSectionHref(domainResourceHref("kv", scope), query, "transactions")}
            label="Inspect active transactions"
          />
        )}
      </Show>
    </>
  );
}

function renderRowFilters(
  scope: KvResourceScope,
  startsWith: string,
  limit: number,
  transactionsRequested: boolean,
) {
  return (
    <DomainDataSection
      id="kv-row-filters"
      title="Row filters"
      description="Filter committed rows by key prefix and page size."
    >
      <Block borderTop borderBottom paddingY="sm">
        <RowFilters
          key={JSON.stringify([startsWith, limit])}
          scope={scope}
          startsWith={startsWith}
          limit={limit}
          transactionsRequested={transactionsRequested}
        />
      </Block>
    </DomainDataSection>
  );
}

export default function KvResourcePage() {
  const route = currentRoute();
  const { area, realm, resource } = routeNames(route);
  const scope = { area, realm, resource };
  const startsWith = route.query.get("startsWith") ?? "";
  const cursor = route.query.get("cursor");
  const cursorTrail = route.query.getAll("cursorTrail");
  const limit = parseLimit(route.query.get("limit"));
  const [lookupKeyDraft, setLookupKeyDraft] = state("");
  const [lookupEncoding, setLookupEncoding] = state<KvKeyEncoding>("utf8");
  const [activeLookup, setActiveLookup] = state<{
    key: string;
    keyEncoding: KvKeyEncoding;
  } | null>(null);
  const concreteFamily = parseConcreteRouteFamilyId(currentRouteFamilySegment());
  const rowsRequested = hasRowsRequest(route.query, ["cursor", "startsWith"]);
  const transactionsRequested = route.query.get("transactions") === "1";
  const detailQuery = createKvResourceDetailQuery(scope);
  const detail = detailQuery.data;
  const lookup = activeLookup();

  function lookUpKey(event: Readonly<Event>) {
    event.preventDefault();
    const key = lookupKeyDraft().trim();

    if (key.length > 0) {
      setActiveLookup({ key, keyEncoding: lookupEncoding() });
    }
  }

  const rowsStatus =
    concreteFamily === null
      ? {
          detail: "Committed row browsing requires a concrete Route Family.",
          label: "Select Route Family",
          tone: "warning" as const,
        }
      : undefined;

  return (
    <DomainPageFrame>
      <Block direction="column" gap="sm">
        <DomainHeader
          compact={true}
          eyebrow="KV resource"
          title={scope.resource}
          description={`${scope.realm} / ${scope.area}`}
          status={rowsStatus}
        />

        <Show when={detailQuery.loading && !detail}>
          <QueryLoadingState
            layout="facts"
            factCount={5}
            description="Loading KV resource measurements..."
          />
        </Show>
        <Show when={detailQuery.error}>
          <QueryErrorState
            title="Unable to load KV resource measurements"
            error={detailQuery.error}
            onRetry={() => void detailQuery.refresh()}
          />
        </Show>
        <Show when={detail}>{(resourceDetail) => renderResourceFacts(resourceDetail)}</Show>

        {renderKeyLookup({
          keyDraft: () => lookupKeyDraft(),
          setKeyDraft: setLookupKeyDraft,
          encoding: lookupEncoding(),
          setEncoding: setLookupEncoding,
          submit: lookUpKey,
          hasRouteFamily: concreteFamily !== null,
        })}

        {concreteFamily !== null && lookup ? (
          <KvValueLookupResult lookup={lookup} routeFamily={concreteFamily} scope={scope} />
        ) : null}

        {renderRowFilters(scope, startsWith, limit, transactionsRequested)}

        {renderCommittedRows({
          scope,
          query: route.query,
          concrete: concreteFamily !== null,
          rowsRequested,
          transactionsRequested,
          activeTransactions: detail?.transactionsActive ?? 0,
          filters: { cursor, cursorTrail, limit, startsWith },
        })}
      </Block>
    </DomainPageFrame>
  );
}
