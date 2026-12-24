import type { AdminSearchResults } from "./search-models";
import { hasText } from "@/shared/present";

const domainLabels: Record<string, string> = {
  kv: "KV",
  lease: "Lease",
  notice: "Notice",
  queue: "Queue",
  rpc: "RPC",
  schedule: "Schedule",
  sessions: "Sessions",
  stream: "Stream",
};

export function searchDomainLabel(domain: string) {
  return domainLabels[domain] ?? domain;
}

/** What the results panel may claim: "nothing matches" only for a complete search. */
export function describeSearch(search: AdminSearchResults) {
  const notes = search.domains
    .filter((domain) => hasText(domain.unavailable))
    .map((domain) => `${searchDomainLabel(domain.domain)}: ${domain.unavailable}`);
  const more = search.domains
    .filter((domain) => hasText(domain.nextCursor))
    .map((domain) => searchDomainLabel(domain.domain));
  if (more.length > 0) {
    notes.push(`More matches in ${more.join(", ")}.`);
  }

  const nothing = hasText(search.id)
    ? `Nothing in memory has the id ${search.id}`
    : `No names start with ${search.query}`;

  return {
    emptyTitle: search.truncated ? "Search is incomplete" : nothing,
    notes,
  };
}
