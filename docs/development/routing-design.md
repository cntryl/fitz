# Fitz Routing and Stream Ordering Design

Status: **authoritative design and implementation contract**

This document defines route patterns used by Fitz reads, subscriptions, watches,
and worker registrations, along with Stream ordering and read semantics.

The authoritative domain meanings remain in
`docs/development/domain-boundaries-spec.md`, and the architectural constraints
remain in `docs/development/architectural-laws.md`. This design does not turn a
live registration into replay, give an ephemeral domain durability, or merge
the application-visible `realm` with the broker-internal `RouteFamily`.

## 1. Decisions

The design makes these decisions explicitly:

1. Fitz route wildcards are whole-segment `*` and `**` matchers.
2. KV, Queue, Schedule, and Lease use generic fixed-depth patterns. Notice and
   RPC use flexible-depth patterns. Stream uses a typed selector grammar. Lease
   mutations reject wildcards; only `SUBSCRIBE`, `UNSUBSCRIBE`, and `LIST`
   accept patterns.
3. Authorization proves that one grant covers the request's complete concrete
   match set. Intersection alone is insufficient.
4. Stream supports all eight literal-or-`*` selectors over
   `{realm}/{area}/{resource}`, plus two deliberate `**` aliases.
5. A Stream selector is ordered by the narrowest scope containing all of its
   possible matches. Literal segments below that scope are filters, not cursor
   dimensions.
6. Global Stream selectors use one real, contiguous, family-global offset
   space. Sorted traversal of independent realms is not global order.

Stream request completion is ordered within one resource, not across
independent resources. Different resources in the same `RouteFamily` may be
executed concurrently, so their client responses may arrive in either order.
Durable resource, area, realm, and family-global offsets plus captured
watermarks are the only cross-resource ordering authority.
7. One family-keyed ordering coordinator serializes only exact global-range
   assignment. Area and realm offsets are assigned by the resource data
   transaction and their counters commit atomically with the records. Resource
   transactions remain concurrent and retry bounded storage conflicts; no
   broader-scope process lock is held through a resource commit.
8. Area, realm, and global watermarks are visibility frontiers. Area and realm
   frontiers follow their atomically committed allocation heads, so failed
   transactions cannot leave gaps. The global completion tracker accepts
   out-of-order committed or skipped ranges and advances only across the
   highest contiguous resolved prefix.
9. Resource and global fragments are the two payload views. Area and realm
   fragments plus sparse filtered selectors use compact locators that hydrate
   global fragments by logical offset. Payloads through 16 KiB therefore occur
   exactly twice; larger payloads occur once in a checked immutable blob.
10. Global Stream continuations are selector-bound snapshots that resume after
    the last examined scope offset, not merely the last returned record.
    Resource-, area-, and realm-scoped READ and LAST responses retain their
    established wire layouts; extending them requires a separately versioned or
    negotiated operation.
11. The new Stream storage layout is a clean break. A broker does not silently
    omit pre-layout history, lazily backfill it, or mix cursor models. Existing
    Stream data must be exported/replayed into a fresh store or intentionally
    reset before activation.

### 1.1 Authority and current implementation

The contract is implemented across the router, domain codecs, and Stream store.
Its normative user-facing behavior is summarized in the client domain
specifications.

## 2. Terms

| Term | Meaning |
| --- | --- |
| Concrete route | A scheme plus literal path segments naming one domain identity. |
| Exact selector | A concrete route used to select exactly one identity. |
| Pattern | A route containing `*` or `**` and describing concrete routes. |
| Match set | Every concrete route that a pattern can match. |
| Read scope | The ordered namespace whose offsets govern a read. |
| Route filter | A realm, area, or resource predicate applied within a broader ordered scope. |
| Record filter | A predicate over record metadata or discriminator values. |
| Watermark | A contiguous durable visibility frontier. Area and realm retain their inclusive frontier representation and have no reserved-only gaps; the global plane uses an exclusive frontier and may contain explicitly resolved skipped offsets. |
| Cursor | A versioned continuation position in one read scope and selector. |
| Live registration | Session-owned state matching future concrete events; it provides no replay. |
| Route family | Broker-internal routing and isolation key, orthogonal to `realm`. |

## 3. Shared route grammar

| Syntax | Meaning |
| --- | --- |
| Literal | Matches that complete segment exactly. |
| `*` | Matches exactly one complete segment. |
| `**` | Matches zero or more complete segments. |

All domains follow these validation rules:

- The scheme is mandatory and must match the operation's domain.
- Empty path segments are invalid.
- Wildcards occupy an entire segment. `user*`, `**suffix`, and
  `prefix*tail` are invalid.
- Routes and patterns are limited to 4 KiB and 64 non-empty path segments.
- Routes and patterns must not contain control characters (Unicode `Cc`,
  including `0x00`). Domain storage keys join segments with a raw `0x00`
  separator, so a segment carrying one would alias another resource's keys.
  The broker rejects such a route with the operation's existing invalid-route
  or invalid-pattern error; clients are not required to pre-validate.
- Concrete operations reject every wildcard. Stream `LAST` and `GET_METADATA`
  also accept the patterns described in Section 8.
- Matching never crosses a `RouteFamily` boundary.
- A missing or unknown `realm` remains missing or unknown; it is never inferred
  from `RouteFamily`.
- Adjacent `**` segments add no expressive power and must be rejected or
  canonicalized to one `**` before retention.
- The broker compiles retained patterns once at registration time.

### 3.1 Generic fixed-depth patterns

For a concrete route of depth `D`:

- Without `**`, a pattern has exactly `D` segments, each literal or `*`.
- With `**`, the non-`**` segments number at most `D`, and the pattern must be
  capable of matching a concrete route of exactly depth `D`.

Separated double-stars remain meaningful where they express ordered literal
subsequences. Stream is excluded from this generic rule and accepts only the
explicit selectors in section 8.

The complete literal-or-`*` basis for a three-segment identity is:

| Realm | Area | Resource | Shape |
| --- | --- | --- | --- |
| Literal | Literal | Literal | `{realm}/{area}/{resource}` |
| Literal | Literal | `*` | `{realm}/{area}/*` |
| Literal | `*` | Literal | `{realm}/*/{resource}` |
| Literal | `*` | `*` | `{realm}/*/*` |
| `*` | Literal | Literal | `*/{area}/{resource}` |
| `*` | Literal | `*` | `*/{area}/*` |
| `*` | `*` | Literal | `*/*/{resource}` |
| `*` | `*` | `*` | `*/*/*` |

### 3.2 Flexible-depth patterns

Notice subscriptions and RPC worker registrations accept any non-empty
sequence of literals, `*`, and `**` within the shared size bounds. A published
Notice route and an RPC request route are still concrete.

### 3.3 Registration limits

KV, Queue, Notice, RPC, Schedule, and Lease cap retained registrations at
1,024 per session, counting exact and wildcard registrations together. These
domains cap the wildcard subset at 128 per session. Stream defaults to 10,000
registrations per session across exact and wildcard selectors and charges
registrations against a broker-wide byte budget. Production safety also
requires explicit limits for matching fanout, queued deliveries, and active
route caches.

Duplicate registrations are idempotent only when the operation's public
identity says they are the same registration. Distinct overlapping patterns
remain independent.

## 4. Authorization

Authorization operates on concrete-route languages:

- A grant must cover every concrete route that the requested pattern can
  select.
- A grant that only intersects the requested pattern is rejected.
- Multiple partial grants are not silently unioned into one covering grant.
- Fixed-depth containment is evaluated after restricting both languages to the
  domain's concrete depth.
- Deliberate aliases are canonicalized before authorization or compared as the
  same domain-restricted language.
- Permission patterns and client selectors are related languages, not the same
  API. Lease observation permissions never grant `ACQUIRE`, `EXTEND`, or
  `RELEASE`.

Permission strings serialize as `{route_pattern}#{access}`, where access is
`read`, `write`, or `*`; the suffix is optional and defaults to `*`. The final
`#...` suffix is authorization metadata: it is parsed and removed before the
route pattern is compiled, and it is never a route segment or part of a Stream
selector. Examples include
`stream://acme/**#read`, `stream://*/orders/*#read`, and
`stream://**#read`. The remaining route language is checked for containment
using the requested operation's required access.

Ingress parsing, authorization classification, dispatch, read planning, and
subscription matching must derive from the same selector classification or
equivalent shared source of truth. A pattern accepted by one layer and
interpreted differently by another is a correctness defect.

## 5. What support means

A pattern is supported only when its grammar, authorization, isolation,
delivery, lifecycle, and recovery behavior are defined and implemented.

### 5.1 Correctness contract

1. Grammar and alias behavior are unambiguous in every layer.
2. Authorization covers the entire match set.
3. Matching, indexes, cursors, and cleanup are isolated by `RouteFamily`.
4. Every multi-route result and live delivery identifies its concrete route.
5. Overlapping retained registrations behave independently unless the domain
   explicitly defines single-delivery selection.
6. The original registration identity remains usable for unsubscription even
   if its execution form is canonicalized.
7. Disconnect removes all session registrations, worker credit, waiters,
   matching-cache references, and ephemeral cursors.
8. Live registrations observe future events only. Replay remains an explicit
   operation of Stream.
9. Invalid patterns, unavailable indexes or watermarks, inventory failures,
   and cursor mismatches return errors instead of narrowing results silently.
10. Restart reconstructs every durable catalog, ordered index, counter, and
    watermark required by the contract.

## 6. Domain overview

| Domain | Concrete identity | Wildcard read | Live pattern operation | Historical replay |
| --- | --- | --- | --- | --- |
| KV | `kv://{realm}/{area}/{resource}` | No | `SUBSCRIBE` / `UNSUBSCRIBE`, generic depth 3 | No; current state only |
| Queue | `queue://{realm}/{area}/{resource}` | `RESERVE`, generic depth 3 | `WATCH` / `UNWATCH`, generic depth 3 | Work with best-effort persistence |
| Notice | Flexible non-empty route | N/A | `SUBSCRIBE`, flexible depth | No; live fanout |
| Stream | `stream://{realm}/{area}/{resource}` | `READ`, typed matrix | `SUBSCRIBE` / `UNSUBSCRIBE`, same matrix | Yes |
| RPC | Flexible non-empty route | No | Worker `REGISTER` / `UNREGISTER`, flexible depth | No; live request/response |
| Lease | `lease://{realm}/{area}/{resource}` | `LIST`, generic depth 3 | `SUBSCRIBE` / `UNSUBSCRIBE`, generic depth 3 | No; ephemeral coordination |
| Schedule | `schedule://{realm}/{area}/{resource}/{operation}` | No route selector for `LIST` | `SUBSCRIBE` / `UNSUBSCRIBE`, generic depth 4 | Durable definitions, live fires |

## 7. Non-Stream domains

### 7.1 KV

| Operation | Route form |
| --- | --- |
| `BEGIN` | Exact resource |
| `GET`, `SCAN`, mutations, commit/rollback | The transaction's exact resource |
| `SUBSCRIBE`, `UNSUBSCRIBE` | Exact or generic depth-3 pattern |

Route wildcards never apply to KV keys. `SCAN` is an ordered key range inside
one concrete resource. An omitted limit resolves to a bounded server default,
and an explicit limit is capped at ingress.

Committed mutation notices carry the concrete resource route and subscription
identity. Failed, rolled-back, or read-only transactions emit no mutation
notice. Exact watches use a concrete-route map; wildcard watches use the shared
matcher. Fanout must scale with matches rather than total registrations.

### 7.2 Queue

| Operation | Route form |
| --- | --- |
| `SEND`, `EXTEND`, `ACK` | Exact queue |
| `RESERVE` | Exact or generic depth-3 selector |
| `WATCH`, `UNWATCH` | Exact or generic depth-3 pattern |

Queue inventory must include every live or persisted queue that may contain
reservable work. Inventory failure is an error, not an empty result. Each
wildcard reservation returns its concrete queue route and remains scoped to
that queue for token validation, extension, and acknowledgement.

Reserve batch size is capped at 1,024. Exact reserve is a direct actor lookup.
A wildcard pass inspects only queues listed with ready messages, in memory or
only stored. It inspects a selected queue at most once, asks it for up to the
remaining batch capacity, and starts with the queue that was served longest
ago to avoid lexical starvation.

Catalog work is bounded separately from the message batch. The number of
matching queues is not limited, because queues without ready messages cost a
pass nothing. A pass stops after 64 inspected queues that had only expired
messages. The request then stays pending and later sweeps go on with it, so an
empty answer means that every listed queue was tried. If the time of the
request ends first, the answer is BUSY. Delayed promotion and inflight
expiration of due queues run before a pass. Watches are readiness hints, not
delivery or replay.

### 7.3 Notice

| Operation | Route form |
| --- | --- |
| `PUBLISH` | Concrete flexible-depth route |
| `SUBSCRIBE` | Exact or flexible-depth pattern |

Notice is ephemeral fanout. Exact subscriptions use a direct map and wildcard
subscriptions use the shared trie. Publishing is proportional to matching
registrations plus delivery cost, and does not depend on other subscriptions.

The family actor hands each publish, with all its targets, to the family's
delivery thread and never waits for a subscriber. The backlog in front of that
thread is bounded by the memory of the waiting publishes, with their messages and
target lists. All families count it together without a lock, and have 128 MiB for
it. A family refuses a publish when it holds as much as is still free. A single
busy family thus stops at 64 MiB and leaves room for a burst of a quiet one, and
_n_ busy families settle at 128/(_n_+1) MiB each. The rule does not depend on how
many families are provisioned. A family that holds less than 64 KiB is never
refused, so together they can exceed the limit by 64 KiB and one publish for each
family. The message is copied out of its incoming frame once per publish, so a
waiting publish does not count against the
[transport limits](../operations/resource-limits.md#transport-byte-admission)
that its publisher needs for other requests. A publish is accepted or refused
for all its targets, whatever their number, so it can exceed the limit by its own
size, and a family without waiting publishes offers one to its whole audience. A
refused publish adds one to `fitz_notice_delivery_drops_total` for each target,
and answers `BUSY` when the publisher asked for an acknowledgement.

The delivery thread finishes one publish before it starts the next, which keeps
the publish order for each subscriber. It offers the publish to every target
first. Then it retries the sessions whose mailbox was full, for at most 5 ms per
publish, or once if 64 publishes are queued behind it. A session that stays full
loses the message, counts one drop, and is offered later messages without any
wait until it accepts one again. If overlapping subscriptions match the same
publish, acceptance by any one of them keeps the session eligible for retries
on the next publish. One session that stops reading therefore loses
only its own messages. Several of them can use up the transport limit of their
family, and then other sessions of that family lose messages too, but not those
of a family that holds little itself. A subscription that ended is skipped, which
counts no drop, so waiting publishes do not reach it. Delivery remains
best-effort. No catalog, cursor, watermark, or replay state is created.

### 7.4 RPC

| Operation | Route form |
| --- | --- |
| `REQUEST` | Concrete flexible-depth route |
| Worker `REGISTER`, `UNREGISTER` | Exact or flexible-depth pattern |

One request is assigned to at most one eligible worker. Registration credit is
owned per registration even when one worker has overlapping patterns. Fairness
must cover exact and wildcard matches without an undocumented priority rule.

The broker matches a newly seen route through an indexed registration trie and
caches the resulting registration IDs for that concrete route. Adding a broad
registration uses a reverse index or bounded incremental reconciliation rather
than scanning an unbounded active-route cache synchronously. Cache invalidation,
pending requests, correlations, worker queues, and active route entries are all
bounded and cleaned on disconnect.

### 7.5 Lease

| Operation | Route form |
| --- | --- |
| `QUERY`, `ACQUIRE`, `EXTEND`, `RELEASE` | Exact depth-3 route |
| `SUBSCRIBE`, `UNSUBSCRIBE`, `LIST` | Exact depth-3 route, or the generic depth-3 wildcard grammar |

The exact route plus `RouteFamily` identifies ownership and fencing; only exact
`ACQUIRE`/`EXTEND`/`RELEASE` mutate it. Observation accepts whole-segment
`*`/`**`: retained subscriptions use the shared indexed matcher, exact LIST is
a keyed lookup, and wildcard LIST scans only the family's bounded ordered
range. LIST never constructs an owned handle. Queries, LIST, and notifications
account for expiration. Timers and wait queues use indexed, bounded state.
Subscriptions do not make ownership durable across restart or reconnect.

### 7.6 Schedule

| Operation | Route form |
| --- | --- |
| `CREATE`, `CANCEL` | Exact depth-4 route |
| `CREATE_BATCH` | Exact route per entry; one atomic batch |
| `LIST` | No client route selector; requires global `schedule://**` read permission |
| `SUBSCRIBE`, `UNSUBSCRIBE` | Exact or generic depth-4 pattern |

Schedule subscriptions accept the complete 16-shape literal-or-`*` basis and
generic depth-4 `**` compositions. Fire notifications contain the concrete
route. Broadcast attempts each matching registration; single mode selects at
most one accepted live handoff using bounded, pruned per-route fairness state.
Neither mode turns a fire notification into durable downstream delivery.

`LIST` reads durable definitions, not notification history. It uses a stable
ordered index, a bounded default/maximum limit, and a versioned snapshot cursor
if snapshot-consistent pagination is promised. A numeric position alone cannot
prevent duplicates or omissions across concurrent create/cancel operations.

## 8. Stream selector contract

Stream concrete identity has exactly three dimensions:

```text
stream://{realm}/{area}/{resource}
```

Append and metadata mutation require a concrete route. `READ`, `SUBSCRIBE`,
and `UNSUBSCRIBE` accept the selectors below. Every `READ` item, including an
exact-resource item, carries its resolved concrete route.

`BEGIN`, `LAST`, and `READ` read a route with the same grammar. `BEGIN` accepts
exactly `stream://{realm}/{area}/{resource}` and returns `INVALID_ROUTE` for any
other route. The other operations return `INVALID_PATTERN` for a route outside
the grammar. A route with further segments is never shortened to its first
three.

`LAST` retains its legacy empty-success response for selectors whose area or
resource segment is `*`, and for their `**` aliases. It returns `INVALID_ROUTE`
for a wildcard realm paired with concrete area and resource segments.

`GET_METADATA` accepts concrete routes, area patterns (`{realm}/{area}/*`),
and realm patterns (`{realm}/*/*` or `{realm}/**`). For a supported pattern it
returns the next offset in that scope. A well-formed selector outside
GET_METADATA's accepted set returns `INVALID_ROUTE`; for example,
`stream://*/orders/created` is valid for READ and SUBSCRIBE but unsupported by
GET_METADATA, so it returns `2002 INVALID_ROUTE`. Malformed wildcard syntax
(including partial segments and disallowed `**` placement) returns
`2003 INVALID_PATTERN` from SUBSCRIBE and UNSUBSCRIBE. Ingress answers most of
them, because it reads the selector for the permission check before the domain
sees the request.
See the [Stream metadata wire layout](../clients/spec/stream-metadata.md) and
[notification selector details](../clients/spec/stream-notifications.md#selector-validation).

### 8.1 Complete selector matrix

| Kind | Selector | Match set | Order and watermark | Route filter |
| --- | --- | --- | --- | --- |
| `Resource` | `{realm}/{area}/{resource}` | One resource | Resource offset | None |
| `Area` | `{realm}/{area}/*` | All resources in one area | Area offset | None |
| `RealmFilterResource` | `{realm}/*/{resource}` | Resource name across one realm | Realm offset | Resource |
| `Realm` | `{realm}/*/*` | All records in one realm | Realm offset | None |
| `GlobalFilterAreaResource` | `*/{area}/{resource}` | Area/resource pair across all realms | Global offset | Area and resource |
| `GlobalFilterArea` | `*/{area}/*` | Area name across all realms | Global offset | Area |
| `GlobalFilterResource` | `*/*/{resource}` | Resource name across all realms/areas | Global offset | Resource |
| `Global` | `*/*/*` | Every record in the family | Global offset | None |

Two `**` aliases are deliberately supported:

| Alias | Canonical execution kind | Equivalent fixed-depth selector |
| --- | --- | --- |
| `{realm}/**` | `Realm` | `{realm}/*/*` |
| `**` | `Global` | `*/*/*` |

The alias and expanded spelling have the same authorization language and read
plan. Registration identity retains the original spelling so an unsubscribe
can remove the registration the client created.

Other Stream `**` forms are rejected by policy. Examples include
`{realm}/{area}/**`, `{realm}/**/{resource}`, `**/{resource}`, and adjacent
`**/**`. They add aliases without adding a new match set to the eight-shape
matrix and make canonical authorization and cursor binding harder.

Reserved internal Stream segments such as `__realm__` and `__area__` are not
valid client area/resource literals where the implementation uses them for
coordination. The family-keyed global coordinator should use internal keyed
actor addressing rather than consume a client route segment, so this design
introduces no `__family__` route.

### 8.2 Watermark rule

The first wildcard dimension determines the ordered scope:

1. No wildcard: resource order.
2. Wildcard resource within a literal area: area order.
3. Wildcard area within a literal realm: realm order.
4. Wildcard realm: family-global order.

A literal below that scope is only a filter. For example,
`stream://*/orders/created` is globally ordered and filtered by area and
resource. It never switches between per-area or per-resource cursors.

## 9. Stream physical design

### 9.1 Typed planning

Parsing produces one typed selector enum shared by authorization, reads, and
subscriptions. Reads select one physical plan:

| Selector kind | Primary execution plan | Governing frontier |
| --- | --- | --- |
| `Resource` | `CompactResourcePage` | Resource committed offset |
| `Area` | `CompactAreaPage` | Area watermark |
| `RealmFilterResource` | Realm-resource posting index, then realm pages | Realm watermark |
| `Realm` | `CompressedCompactRealmPage` | Realm watermark |
| `GlobalFilterAreaResource` | Global area-resource posting index, then global pages | Global watermark |
| `GlobalFilterArea` | Global area posting index, then global pages | Global watermark |
| `GlobalFilterResource` | Global resource posting index, then global pages | Global watermark |
| `Global` | `CompactGlobalPage` | Global watermark |

Exact resource and global fragments are payload-bearing. Area and realm
fragments carry checked global locators, and posting indexes carry checked
parent-scope locators. Readers cache each distinct parent fragment during a
read slice. Bodies plus metadata totaling at most 16 KiB are inline in the two
payload views; larger payloads are stored once in an immutable blob keyed by
family-global offset, with checksum-verified references in both views.

### 9.2 Key registry

Existing resource, area, and realm tags remain unchanged. This design reserves
the following free tags, subject to a final registry collision check during
implementation:

| New citizen | Prefix | Key scope |
| --- | ---: | --- |
| Global counter | `0x12` | `[family]` |
| Global watermark | `0x13` | `[family]` |
| Global discriminator | `0x14` | `[family][global_offset]` |
| Family writer epoch | `0x15` | `[family]` |
| Compact global fragment | `0xEB` | `[family][bucket][first_global_offset][generation]` |
| Realm-resource posting fragment | `0xEC` | `[family][realm][resource][bucket][first_realm_offset][generation]` |
| Global-area posting fragment | `0xED` | `[family][area][bucket][first_global_offset][generation]` |
| Global-resource posting fragment | `0xEE` | `[family][resource][bucket][first_global_offset][generation]` |
| Global-area-resource posting fragment | `0xEF` | `[family][area][resource][bucket][first_global_offset][generation]` |
| Large payload blob | `0xF0` | `[family][global_offset]` |

The family is encoded as storage partition/isolation state, never as a route
segment and never derived from `realm`.

### 9.3 Global page record

The global page key supplies the global page start; entry position supplies the
global offset. Each entry contains enough data to return the record without
opening a resource actor:

```text
GlobalPageRecord {
    realm,
    area,
    resource,
    resource_offset,
    area_offset,
    realm_offset,
    body,
    metadata,
    created_at
}
```

The exact concrete route is reconstructed once per contiguous source run and
shared by routed response items. A global read exposes the global offset in
addition to narrower offsets that are stable at the visibility boundary.

### 9.4 Posting entries

Posting indexes preserve the order of their parent scope:

- A realm-resource posting page stores sparse realm offsets and the realm page
  locator needed to fetch their records.
- Global posting pages store sparse global offsets and global page locators.
- Resource, wider-scope data, and posting writes are immutable commit fragments
  split at fixed 64-offset bucket boundaries and keyed by their exact first
  assigned scope offset. Appending never reads or rewrites historical payload
  fragments, and concurrent resource commits write distinct keys instead of
  contending on a mutable tail page.
- Background compaction may merge adjacent fragments into larger pages after
  they are below the governing watermark. Readers accept both representations.
- One synchronous maintenance slice compacts at most one bucket and examines at
  most 4 MiB. A tick runs once per second and family. It goes on with further
  slices until the work is done or they have taken 200 ms. Each further slice
  waits in the same queue as client commands, behind those already queued.
  Maintenance commits are buffered: their sources are already committed, so a
  power loss undoes a replacement as a whole and loses no event.
- A commit queues a bucket of the resource, area, realm, or global scope only
  when it can hold more than 8 fragments: when the commit crosses a multiple of
  8 offsets after the first 8, or fills the bucket. Compacting a realm or global
  page queues those of its posting buckets that index more than 8 of its
  records. Work therefore grows with the events written, not with the number of
  resources, and the last bucket of a scope can hold up to 16 fragments until
  the next step.
- The queue holds at most 4,096 bucket names per family. A bucket that does not
  fit stays readable, and discovery finds it again. Discovery reads the family
  after a restart, and after the queue overflowed, in parts of at most 1,024
  rows or 1 MiB per slice. It pauses while 2,048 buckets are queued.
  `fitz_stream_maintenance_attempts_total`, `_failures_total`,
  `_retries_total`, and `_buckets_compacted_total` expose process-local
  maintenance progress. A retry is counted only when this process previously
  observed the failed attempt; restart discovery is a fresh attempt.
  The Tokio-owned background loop only enqueues an internal Stream command;
  bucket discovery, merging, and transactions execute synchronously on the
  domain actor. Failures are logged and retained for a later command rather
  than failing the actor or emitting a client notification.
  Each replacement uses one more than the highest source generation and fails
  closed on generation exhaustion. Replacement and source deletion commit
  atomically, and maintenance emits no client notification.
- Posting fragments are batched and compact; they contain no body or metadata
  copy.
- Every posting entry is written in the same transaction as its parent page.
- A posting miss below the governing read frontier advances the cursor to that
  frontier, so an empty suffix can complete.

## 10. Stream commit, concurrency, and global order

Stream commit ordering is specified in
[routing-design-stream-commit.md](routing-design-stream-commit.md).

## 11. Stream read semantics

### 11.1 Snapshot boundary

During Stream persistence, an exact read of an affected resource waits for
finalization. Other resources stay readable. Area, realm and global scans use
the pre-submission visibility ends even if new rows are already readable in
local storage. Inline and registered filters use the same bounds.


The first page of a global read captures the family-global watermark. Every
global continuation is bounded by that captured watermark, producing a stable
finite snapshot. A page that ends early, at its item limit, byte budget, or scan
bound, has `has_more=true` and carries the token and the watermark, also when a
filter removed all of its events. The last page, with `has_more=false`, carries
neither, so a client that echoes what it got starts a new read. Records committed
later require a new read or live subscription. Resource reads remain ungated.
Area and realm reads retain their legacy wire contract and use the current
committed frontier on each request; they do not claim snapshot pinning without a
versioned cursor.

An initial `from_offset` is inclusive. A continuation resumes strictly after
the last examined scope offset. The two forms are never interpreted
interchangeably.

A read that examines nothing, because it starts at or past the frontier or has a
zero limit, names the offset before `from_offset` on its axis. A global read
also binds its integrity token to the unchanged request offset, so resuming the
returned cursor cannot skip a record. Area, realm, and global leave the axis
absent at offset 0. `last_resource_offset` has no presence byte, so an exact
resource page reports 0 there and the client recognizes it by the absent area
offset. See the [client replay
contract](../clients/spec/stream.md#client-replay-and-follow-contract).

### 11.2 Global structured cursor and wire boundary

The structured snapshot cursor is encoded only for selectors governed by the
family-global watermark: `stream://**`, `stream://*/*/*`, and the three global
filtered forms. Their event records add `global_offset` after `realm_offset`,
and their cursor adds `last_global_offset`, the integrity token, and the
captured watermark.

Existing resource-, area-, and realm-scoped READ responses keep the prior
record and cursor byte layout. LAST also keeps the prior record layout. The
broker must not insert an absent `global_offset` presence byte into those
records or append snapshot fields to those cursors: even an absent optional
value changes field positions for existing decoders. Extending those operations
requires a new message type or explicit protocol-version negotiation.

A cursor is versioned, integrity-protected, and binds at least:

```text
ReadCursor {
    version,
    route_family,
    canonical_selector_kind,
    canonical_selector_values,
    read_scope,
    last_examined_scope_offset,
    captured_watermark,
    stable_record_filter_digest,
    page/work-budget version
}
```

The filter digest uses a stable specified encoding/hash, not a process-random
or implementation-default hasher. The broker rechecks current authorization on
every page. It rejects a cursor used with another family, selector, filter,
scope, or incompatible budget/version.

The cursor advances across:

- route-filter nonmatches,
- records suppressed by TTL/compaction metadata,
- emitted record-filter markers,
- byte-limit boundaries,
- examined-work exhaustion, and
- pages that return zero records.

### 11.3 Route and record filtering

Route filters are pushed into posting indexes and never emitted as response
items. Record filters run after the route-selected record is fetched and retain
the existing Stream semantics: a filtered record or compact filtered range is
emitted when the protocol requires it, consumes result budget, and advances in
the governing scope.

Permission filtering is never performed record by record. The complete selector
must be authorized before reading.

### 11.4 Work bounds

Every read enforces server defaults and maxima for:

- returned items,
- returned bytes,
- examined parent offsets,
- posting entries examined,
- storage pages fetched,
- elapsed synchronous work slice, and
- cursor size/version.

Area, realm, and direct global fragment reads start at the containing 64-offset
bucket but fetch only the fragments needed to cover the skipped bucket slots,
the requested result budget, and one `has_more` sentinel, subject to the hard
examined-work cap. A small result limit therefore does not decode the full
1,024-fragment safety window.

For a global read, `has_more` means more work may remain below the captured
watermark. For a legacy-scope read, it means more work may remain below the
frontier used by that request. On
work exhaustion, the response can contain no records and still return a
forward-moving continuation. Repeated continuation must eventually reach the
watermark even for a selector with no matches.

## 12. Stream subscriptions

`SUBSCRIBE` and `UNSUBSCRIBE` use the same typed selector matrix as reads, but
subscriptions remain live and session-scoped:

- Each family indexes the canonical keys in the Stream selector grammar. A
  committed route is parsed once and probes up to eight keys.
- The original selector string identifies a registration. Distinct aliases
  share a canonical bucket and keep independent registration IDs.
- Each canonical bucket has one monotonic notification sequence. A commit
  matched to the bucket consumes a sequence even when enqueue or later delivery
  fails. NOTIFY carries this sequence as an additive JSON `seq` field.
- Capability 4 adds the bucket's starting `next_seq` as a trailing u64 in a
  successful SUBSCRIBE ACK. A duplicate SUBSCRIBE reuses the existing
  registration's original `next_seq`, including while its earlier jobs remain
  queued; it does not advance the acknowledged baseline.
- A matching bucket produces one job. Matching jobs share the commit metadata,
  and each job reuses one encoded sequence payload across its targets. The
  highest registration ID at enqueue time bounds delivery. Unsubscribe and
  disconnect retire work for the removed ID.

Delivery waits only for the selector's governing visibility frontier:

| Selector kinds | Delivery frontier |
| --- | --- |
| `Resource` | Resource commit visibility |
| `Area` | Area watermark |
| `RealmFilterResource`, `Realm` | Realm watermark |
| All global kinds | Global watermark |

A narrow registration must not wait behind an unrelated broader-scope gap.
Each delivery carries the concrete route and only offsets that are readable at
that frontier. A broader offset is not advertised as resumable before its page,
posting entry, and watermark are visible. Visibility advancement caused by a
terminally skipped or explicitly abandoned reservation also drains pending
deliveries; it does not depend on a later publish event arriving by chance.

Historical-to-live handoff needs an explicit checkpoint protocol. Until one is
defined, clients subscribe and read with documented race handling and
deduplication; the broker must not imply an atomic handoff that it does not
persist.

Ready and parked work have separate capacity. Each stage retains at most
5,000 jobs and 65,536 outstanding delivery attempts per family, plus
32 MiB of charged bytes across the broker. A job costs 512 bytes plus the
concrete route, canonical selector path, and encoded commit payload lengths.
Ready dispatch rotates across buckets in FIFO order within each bucket and
processes at most 64 jobs and 64 targets per actor turn.

Parked work is indexed by scope and required offset. Area and realm
watermarks are inclusive, and the global watermark is exclusive. The broker
promotes eligible work when ready capacity is available and rechecks up to
16 parked scopes per maintenance turn. Before deferred dispatch, the broker
discards commits whose first global offset precedes the persisted resource
DROP cutoff. Capacity rejection and failed handoffs can lose live hints.
Readers recover committed history through durable reads.

## 13. Storage activation, recovery, and compaction

### 13.1 Clean-break activation

The global page, postings, counter, discriminator, watermark, and cursor model
form one new Stream storage generation. Activation follows Fitz's existing
clean-break policy:

- A fresh/empty family initializes the new marker and all citizens lazily.
- A family containing an older Stream generation is rejected with
  `ResetRequired` before reads or writes are accepted.
- The broker performs no compatibility scan, hydration, mixed-layout read,
  lazy backfill, or silent “global order starts now” behavior.
- Operators preserve history by exporting/replaying source events into a fresh
  store before cutover, or intentionally clear and rebuild Stream state.
- Rollback restores the previous broker together with its matching store
  snapshot.

This is deliberately stronger than allowing global reads to omit old history.
If preservation requirements later demand an automated conversion, it must be
an explicit offline migration with a separately reviewed order-assignment
contract, not a hidden activation path.

### 13.2 Boot recovery

For the new generation, boot validation loads the global reservation head and
watermark, then fences old writers by advancing the persisted family epoch.
Atomic global page fragments identify durable records; missing reservations
below the head become terminal skipped ranges only after that fence. A
missing/stale global counter is repaired to at least one past the highest
durable global fragment. Recovery finds that tail with a reverse, single-row
fragment scan rather than materializing the family history. Area and realm
counters require no reservation
recovery because they commit atomically with their records. Posting indexes
must not claim offsets without their parent transaction. Recovery completes
before Stream traffic for the family is accepted.

Recovery never derives `realm` from the family, never uses observability as a
correctness signal, and never advances a watermark across a reservation whose
outcome could still change.

### 13.3 TTL and compaction

TTL and page compaction update all ordered views consistently. Removing an
expired body must not leave a posting entry that causes an invalid fetch or a
cursor that can no longer advance. D4 persists the original absolute
expiration on every data record and posting.
Readers apply that deadline before payload or blob hydration. A compacted Midge
row receives a physical TTL ending at the latest contained deadline, so
fragment merging cannot extend a logical record lifetime or reclaim a live
record early. Uncompacted positional fragments retain logical deadlines but no
independent physical TTL; otherwise an older fragment could disappear while a
newer fragment in the same bucket remains, making an expired prefix
indistinguishable from corruption. Compaction retains a body-free positional
range tombstone when every record has expired; sparse postings can be removed
because they carry explicit offsets. Implementations may remove corresponding
postings transactionally or retain compact tombstone/range metadata, provided:

- parent-scope offset continuity remains explicit,
- a reader can advance to its governing frontier,
- no expired record is returned,
- restart reconstruction reaches the same state, and
- compaction work is bounded.

## 14. Implemented sequence

1. The typed Stream selector grammar is the sole classifier used by ingress,
   authorization, dispatch, reads, subscriptions, codecs, and tests.
2. The new Stream storage generation provides a durable global reservation
   head, atomic area/realm committed heads, exact global reservations, and a
   family-keyed global completion tracker.
3. Immutable global page/discriminator/posting fragments are written atomically with
   existing record views, then report committed or skipped range outcomes.
4. Direct global-page reads and the structured cursor replace sorted-realm
   traversal; composite realm continuation state has been removed.
5. Four posting indexes serve all filtered selector plans.
6. Subscriptions are gated on their governing visibility frontier and expose only
   readable offsets.
7. Examined-work limits, zero-result continuations, cursor integrity, and
   parent-fragment reuse bound sparse reads.
8. Recovery and activation validation cover every new storage citizen.
9. Correctness tests are part of the workspace suite.

## 15. Required tests

### 15.1 Shared grammar and authorization

- Exact routes, every independent `*`, and beginning/middle/trailing `**` in
  generic-pattern domains; adjacent `**` is rejected or canonicalized.
- Empty segments, wrong schemes, partial wildcards, excessive depth/size, and
  patterns incapable of matching the required concrete depth.
- Full grant coverage, insufficient intersection rejection, alias equivalence
  in both directions, permission-suffix stripping, and no accidental grant union.
- Route-family isolation, duplicates, overlaps, registration caps, and cleanup.

### 15.2 Domain behavior

- KV transaction resource isolation, bounded scans, and committed-only notices.
- Queue exact/wildcard reserve, routed results, batch cap, cross-queue fairness,
  delayed/inflight processing, restart inventory, and pre-mutation over-cap
  rejection.
- Notice flexible-depth matching, fanout bounds, slow consumers, and no replay.
- RPC wildcard/exact selection, overlaps, credit, FIFO/correlation, incremental
  reconciliation, unregistration, timeout, and disconnect cleanup.
- Lease wildcard observation (`SUBSCRIBE`/`UNSUBSCRIBE`/`LIST`), exact-only
  mutation, expiration, fencing, exact watches, and restart loss of ephemeral
  state.
- Schedule depth-4 matching, global `LIST` authorization, bounded and stable
  pagination, broadcast, single fairness, and cursor pruning.

### 15.3 Stream selectors and reads

- All eight selector kinds and both aliases through parser, authorization,
  codec, planner, storage, and subscription paths.
- Every noncanonical Stream `**` near-miss and reserved literal is rejected;
  every multi-route result and live delivery carries its concrete route.
- Initial-offset inclusivity, continuation exclusivity, and a stable captured
  global watermark while concurrent commits continue.
- Cursor advancement across route nonmatches, record-filter markers, TTL
  tombstones/ranges, byte limits, work limits, and zero-result pages.
- Global cursor rejection for family, selector, filter, scope, integrity, or
  version mismatch; legacy scopes reject structured snapshot cursor fields.
- Sparse posting reads whose last match is far below the watermark still
  complete at the watermark.

### 15.4 Global order and recovery

- Interleaved multi-realm commits receive contiguous, non-overlapping batch
  ranges, while two route families retain independent sequences.
- Concurrent commits to different resources can overlap after range assignment
  without a broader-scope lock or shared tail-page write.
- A later range may commit first while the watermark stops at the earlier gap;
  resolving the earlier range advances across both.
- Transaction failure writes no page, posting, discriminator, metadata, area
  counter, or realm counter row; only its already-advanced global reservation
  resolves as skipped so no watermark can stall.
- Retry of one logical commit reuses its unresolved reservation.
- Advancing the family writer epoch rejects a slow old-epoch transaction even
  when it began before the fence transaction.
- Restart repairs a missing/stale global counter from durable pages and may
  advance the watermark through fenced, absent reservations classified as
  skipped.
- Direct global pagination remains strictly ordered across realm boundaries.
- Storage activation rejects an older generation before traffic.
- TTL/compaction keeps global pages, postings, sidecars, and cursors coherent.

A pattern is public only when it satisfies the correctness contract and its
applicable tests. Grammar, authorization, ordering, identity, lifecycle,
recovery, and migration behavior must be complete.
