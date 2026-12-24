import { AppApiError } from "@/shared/errors/api";

/** Names that one page of a domain list holds. */
export const NAME_PAGE_LIMIT = 50;

/** The query that asks for the page at `cursor`; without one, the first page. */
export function namePageQuery(cursor: string | undefined) {
  return { cursor, limit: NAME_PAGE_LIMIT };
}

/**
 * Loads the page at `cursor`. The broker refuses a cursor of another Route
 * Family or list, which an address can still hold; the list then starts again,
 * and `refusedCursor` says so.
 */
export async function loadNamePage<Page extends object>(
  cursor: string | undefined,
  load: (cursor?: string) => Promise<Page>,
): Promise<Page & { readonly refusedCursor?: string }> {
  try {
    return await load(cursor);
  } catch (error) {
    if (cursor === undefined || !(error instanceof AppApiError) || error.status !== 400) {
      throw error;
    }
    const first: Page = await load();
    return { ...first, refusedCursor: cursor };
  }
}
