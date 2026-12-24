import { state } from "@askrjs/askr";
import { watch } from "@askrjs/askr/resources";
import { navigate, updateRouteQuery } from "@askrjs/askr/router";
import { Block, Button } from "@askrjs/themes/components";
import { currentRouteFamilySegment } from "@/shared/navigation/domains";
import { hasText, isPresent } from "@/shared/present";

/**
 * What the list showed last, while another page of the same list loads. The
 * table and its search box then stay mounted, with their text and focus. A list
 * is one `scope` in the current Route Family.
 */
export function useShownPage<Page>(
  page: Page | null | undefined,
  scope: readonly (string | undefined)[],
  failed: boolean,
): Page | undefined {
  const [held] = state<{ list?: string; page?: Page }>({});
  const cell = held();
  const list = [currentRouteFamilySegment(), ...scope].join("/");
  if (isPresent(page)) {
    cell.list = list;
    cell.page = page;
    return page;
  }
  return !failed && cell.list === list ? cell.page : undefined;
}

/** Takes a cursor that the broker refused out of the address, without a history entry. */
export function useClearRefusedCursor(refused: string | undefined) {
  watch(
    () => refused,
    (cursor) => {
      if (hasText(cursor)) updateRouteQuery({ after: null }, { history: "replace" });
    },
  );
}

/** A pager button goes away with its page, so focus moves to the list that changed. */
function focusList(headingId: string) {
  requestAnimationFrame(() => {
    document.querySelector<HTMLElement>(`#${headingId}`)?.focus();
  });
}

export interface InventoryPagerProps {
  readonly after: string | null | undefined;
  readonly headingId: string;
  /** The address of the list's first page. */
  readonly href: string;
  readonly nextAfter: string | null | undefined;
}

/** The way on to the next page of names, and back to the first one. */
export function renderInventoryPager({ after, headingId, href, nextAfter }: InventoryPagerProps) {
  const open = (cursor?: string) => {
    navigate(hasText(cursor) ? `${href}?${new URLSearchParams({ after: cursor })}` : href);
    focusList(headingId);
  };
  return (
    <Block direction="row" gap="sm">
      {hasText(after) ? (
        <Button
          variant="outline"
          onPress={() => {
            open();
          }}
        >
          First page
        </Button>
      ) : null}
      {hasText(nextAfter) ? (
        <Button
          variant="outline"
          onPress={() => {
            open(nextAfter);
          }}
        >
          Next page
        </Button>
      ) : null}
    </Block>
  );
}
