import { For, Show } from "@askrjs/askr/control";
import { Block, Button } from "@askrjs/themes/components";
import type { AdminSearchDomain, AdminSearchResults } from "./search-models";
import { searchDomainLabel } from "./search-status";
import { hasText } from "@/shared/present";

/** Moves through the pages of one domain. No domain goes back to the start. */
export type SearchPageHandler = (domain?: AdminSearchDomain, cursor?: string) => void;

export default function SearchPager({
  cursor,
  onPage,
  search,
}: {
  readonly cursor?: string;
  readonly onPage: SearchPageHandler;
  readonly search?: AdminSearchResults | null;
}) {
  const more = (search?.domains ?? []).filter((domain) => hasText(domain.nextCursor));

  return (
    <Block direction="row" gap="sm" wrap={true}>
      <Show when={cursor}>
        <Button
          type="button"
          variant="outline"
          size="sm"
          onPress={() => {
            onPage();
          }}
        >
          First page
        </Button>
      </Show>
      <For each={more} by={(domain) => domain.domain}>
        {(domain) => (
          <Button
            type="button"
            variant="outline"
            size="sm"
            onPress={() => {
              // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- the broker named this domain in its own answer.
              onPage(domain.domain as AdminSearchDomain, domain.nextCursor);
            }}
          >
            Next {searchDomainLabel(domain.domain)} results
          </Button>
        )}
      </For>
    </Block>
  );
}
