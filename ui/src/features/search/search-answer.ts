import type { AdminSearchRequest } from "./search-models";

/** What an answer was asked for, to tell it from one for another page. */
export function answerKey(request: AdminSearchRequest) {
  return JSON.stringify([
    request.query,
    request.routeFamily ?? null,
    request.domain ?? null,
    request.realm ?? null,
    request.area ?? null,
    request.cursor ?? null,
  ]);
}
