export type AdminSearchDomain =
  | "sessions"
  | "kv"
  | "stream"
  | "queue"
  | "schedule"
  | "lease"
  | "notice"
  | "rpc";

export interface AdminSearchRequest {
  area?: string;
  /** nextCursor of one domain, sent with that domain. */
  cursor?: string;
  /** Wait this long before asking, for a search that follows typing. */
  delayMs?: number;
  domain?: AdminSearchDomain;
  /** Exact lookup by id, sent with an empty query. */
  id?: string;
  limit?: number;
  operation?: string;
  query: string;
  realm?: string;
  resource?: string;
  routeFamily?: string;
}

export interface AdminSearchResult {
  area?: string;
  domain: string;
  health?: string;
  href: string;
  id: string;
  kind: string;
  matchedFields: string[];
  metadata: Record<string, string>;
  operation?: string;
  realm?: string;
  resource?: string;
  routeFamily?: string;
  summary: string;
  title: string;
}

export interface AdminSearchDomainPage {
  domain: string;
  /** Set when the domain may hold more matches. */
  nextCursor?: string;
  /** Why some of the domain was not searched. */
  unavailable?: string;
}

export interface AdminSearchResults {
  /** The `answerKey` of the request that this answers. */
  asked?: string;
  domain?: string;
  domains: AdminSearchDomainPage[];
  /** Set when this answers a lookup by id and not a search of names. */
  id?: string;
  limit: number;
  query: string;
  results: AdminSearchResult[];
  routeFamily?: string;
  total: number;
  truncated: boolean;
}
