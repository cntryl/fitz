import { createQuery, defineQuery, queryScope } from "@askrjs/askr/data";
import { answerKey } from "./search-answer";
import { searchService } from "./search-service";
import { AppApiError } from "@/shared/errors/api";
import type { AdminSearchRequest, AdminSearchResults } from "./search-models";
import { hasText } from "@/shared/present";

const searchQueries = queryScope("search");
const adminSearchQuery = defineQuery<AdminSearchRequest, AdminSearchResults>({
  key: (request) =>
    searchQueries.key(
      "admin",
      request.query,
      request.routeFamily,
      request.domain,
      request.realm,
      request.area,
      request.resource,
      request.operation,
      request.id,
      request.cursor,
      request.limit ?? 50,
    ),
  fetch: (request, { signal }) => runAdminSearch(request, signal),
});

/** Resolves after `ms`, or rejects as soon as the request is given up. */
function pause(ms: number, signal: Readonly<AbortSignal>) {
  return new Promise<void>((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(new DOMException("Search replaced", "AbortError"));
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
  });
}

export async function runAdminSearch(
  request: AdminSearchRequest,
  signal: Readonly<AbortSignal>,
): Promise<AdminSearchResults> {
  if (!request.query.trim() && !hasText(request.id)) {
    return {
      domains: [],
      limit: request.limit ?? 50,
      query: "",
      results: [],
      routeFamily: request.routeFamily,
      total: 0,
      truncated: false,
    };
  }

  // A search while typing waits for a pause; the next key gives it up.
  if (request.delayMs !== undefined && request.delayMs > 0) await pause(request.delayMs, signal);
  return { ...(await firstPageIfRefused(request, signal)), asked: answerKey(request) };
}

/**
 * A cursor in the address can belong to another family or search. The answer
 * is then the first page.
 */
async function firstPageIfRefused(request: AdminSearchRequest, signal: Readonly<AbortSignal>) {
  try {
    return await searchService.searchAdminState(request, { signal });
  } catch (error) {
    const refused =
      hasText(request.cursor) &&
      error instanceof AppApiError &&
      error.message === "Invalid search cursor";
    if (!refused) throw error;
    return searchService.searchAdminState({ ...request, cursor: undefined }, { signal });
  }
}

export function createAdminSearchQuery(request: AdminSearchRequest) {
  return createQuery(adminSearchQuery, request);
}

export type { AdminSearchRequest, AdminSearchResults } from "./search-models";
