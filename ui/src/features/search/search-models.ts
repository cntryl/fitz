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
  readonly area?: string;
  /** nextCursor of one domain, sent with that domain. */
  readonly cursor?: string;
  /** Wait this long before asking, for a search that follows typing. */
  readonly delayMs?: number;
  readonly domain?: AdminSearchDomain;
  /** Exact lookup by id, sent with an empty query. */
  readonly id?: string;
  readonly limit?: number;
  readonly operation?: string;
  readonly query: string;
  readonly realm?: string;
  readonly resource?: string;
  readonly routeFamily?: string;
}

export interface AdminSearchResult {
  readonly area?: string;
  readonly domain: string;
  readonly health?: string;
  readonly href: string;
  readonly id: string;
  readonly kind: string;
  readonly matchedFields: readonly string[];
  readonly metadata: Readonly<Record<string, string>>;
  readonly operation?: string;
  readonly realm?: string;
  readonly resource?: string;
  readonly routeFamily?: string;
  readonly summary: string;
  readonly title: string;
}

export interface AdminSearchDomainPage {
  readonly domain: string;
  /** Set when the domain may hold more matches. */
  readonly nextCursor?: string;
  /** Why some of the domain was not searched. */
  readonly unavailable?: string;
}

export interface AdminSearchResults {
  /** The `answerKey` of the request that this answers. */
  readonly asked?: string;
  readonly domain?: string;
  readonly domains: readonly AdminSearchDomainPage[];
  /** Set when this answers a lookup by id and not a search of names. */
  readonly id?: string;
  readonly limit: number;
  readonly query: string;
  readonly results: readonly AdminSearchResult[];
  readonly routeFamily?: string;
  readonly total: number;
  readonly truncated: boolean;
}
