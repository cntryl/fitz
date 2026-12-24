import { For, Show } from "@askrjs/askr/control";
import { Link, updateRouteQuery } from "@askrjs/askr/router";
import { Block } from "@askrjs/themes/components";
import { QueryCompactEmptyState, QueryErrorState, QueryLoadingState } from "./query-state";
import SearchPager from "@/features/search/search-pager";
import { answerKey } from "@/features/search/search-answer";
import { createAdminSearchQuery } from "@/features/search/search-query";
import { describeSearch } from "@/features/search/search-status";
import {
  currentRouteFamilySegment,
  domainScopeHref,
  formatFitzRoute,
  type DomainSegment,
} from "@/shared/navigation/domains";
import { hasText } from "@/shared/present";

export const SEARCH_CURSOR_QUERY_PARAM = "searchCursor";
const TYPING_PAUSE_MS = 250;

export interface InventorySearchProps {
  readonly area?: string;
  readonly cursor?: string;
  readonly domain: DomainSegment;
  readonly realm?: string;
  /** With `realm` and `area`, search the operations of this resource. */
  readonly resource?: string;
  readonly text: string;
}

/**
 * The names below a realm and area that start with `text`, from the server, so
 * that a match outside the loaded page of the inventory is found too.
 */
export default function InventorySearch({
  area,
  cursor,
  domain,
  realm,
  resource,
  text,
}: InventorySearchProps) {
  // A whole route, as the pages display it, is not relative to this page.
  const route = text.includes("://");
  const request = {
    area: route ? undefined : area,
    cursor,
    delayMs: TYPING_PAUSE_MS,
    domain,
    limit: 50,
    query: route || !hasText(resource) ? text : `${resource}/${text}`,
    realm: route ? undefined : realm,
    routeFamily: currentRouteFamilySegment(),
  };
  const search = createAdminSearchQuery(request);
  // An answer for another page or other text must not say what matches here.
  const answer = search.data?.asked === answerKey(request) ? search.data : null;
  const status = answer ? describeSearch(answer) : null;
  const results = answer?.results ?? [];

  return (
    <Block direction="column" gap="sm">
      <Show when={!answer && !search.error}>
        <QueryLoadingState description="Searching..." />
      </Show>
      <Show when={search.error}>
        <QueryErrorState
          title="Unable to search"
          error={search.error}
          onRetry={() => void search.refresh()}
        />
      </Show>
      <For each={status?.notes ?? []} by={(note) => note}>
        {(note) => <p class="domain-muted">{note}</p>}
      </For>
      <Show when={status && results.length === 0}>
        <QueryCompactEmptyState
          title={status?.emptyTitle ?? ""}
          description="Matching is from the start of a name and is case-sensitive."
        />
      </Show>
      <ul aria-label="Matching names">
        <For each={results} by={(result) => result.id}>
          {(result) => (
            <li>
              <Link
                class="domain-link-cell"
                href={domainScopeHref(domain, result, result.routeFamily)}
              >
                {formatFitzRoute(domain, result)}
              </Link>
            </li>
          )}
        </For>
      </ul>
      <SearchPager
        cursor={cursor}
        onPage={(_domain, next) => {
          updateRouteQuery({ [SEARCH_CURSOR_QUERY_PARAM]: next ?? null }, { history: "replace" });
        }}
        search={answer}
      />
    </Block>
  );
}
