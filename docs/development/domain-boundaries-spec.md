# Fitz Domain Boundaries Specification

**Status**: Authoritative
**Audience**: Fitz maintainers, reviewers, and domain implementers
**Purpose**: Define the strict responsibilities, limits, and interaction rules for Fitz domains so the system stays coherent, predictable, and maintainable as it grows.
**Scope**: Notice, Stream, KV, Queue, RPC, Lease, and Schedule. This is an internal architectural contract, not end-user documentation.

## Intent

Fitz domains are intentionally narrow. Each domain owns one class of distributed systems problem and must stay narrow enough that its guarantees remain legible years from now. This document exists to stop domain drift before it becomes implementation drift.

This document defines the intended architectural contract. Current implementation and current tests are the proof surface. If they diverge from this specification, treat that as a contract bug and resolve it explicitly.

This specification is prescriptive:

- clarity outranks convenience
- separation outranks clever abstraction
- explicit guarantees outrank inferred behavior
- long-term maintenance outranks short-term ergonomics
- domain boundaries are safety rails, not suggestions

Use [architectural-laws.md](architectural-laws.md) as the review gate for every change that touches guarantees, durability, disconnect behavior, cross-domain composition, or observability semantics. This document explains how those laws apply to the individual Fitz domains.

## System Rules

These rules apply to every domain in this document:

- Sessions are ephemeral. Disconnect destroys session-owned state.
- Broker-side recovery exists only for explicitly persisted committed state.
- `realm` is an opaque, application-defined namespace boundary. It may represent a tenant, department, cost center, user, environment, or any other developer-chosen partition.
- RouteFamily is a hard isolation boundary. Cross-family delivery, replay, or state bleed is a contract violation.
- `realm` and RouteFamily are separate axes. They must never be inferred, aliased, substituted, or defaulted from one another.
- Durable and ephemeral behavior must never be described with the same language.
- A domain may compose with another domain, but it must not silently inherit the other domain's guarantees.
- If a workflow needs multiple guarantees, it must compose multiple domains explicitly.
- If a guarantee is not stated here, clients must not infer it from implementation convenience.

## Domain Matrix

| Domain | Purpose | Durable State | Live State Lost On Disconnect Or Restart | Recovery Owner |
| --- | --- | --- | --- | --- |
| Notice | Live fanout to connected subscribers | None | subscriptions and delivery state | Client re-subscribes |
| Stream | Durable append and replay | committed records, offsets, watermarks | append sessions and live subscriptions | Client resumes from its own offsets |
| KV | Current authoritative state | committed values | open transactions and live locks | Broker recovers committed state; client restarts transactions |
| Queue | Work delivery with reservation and redelivery | messages and indexes persisted in the background on a best-effort basis | inflight ownership, tokens, warm actors, unpersisted mutations | Broker recovers persisted backlog; client handles loss and redelivery |
| RPC | Live request and response dispatch | None | workers, pending requests, reply routing | Caller and worker retry explicitly |
| Lease | Single-broker ownership coordination | None | ownership, fencing tokens, waiters | Client reacquires |
| Schedule | Durable timing intent (except explicit memory mode) | definitions and pending fire claims when persistence is enabled | live subscriptions | Broker reloads timing intent; client rebuilds subscriptions |

## 1. Domain Responsibility

### Notice

Notice provides ephemeral fanout of live events to connected subscribers. It supports current-process awareness and does not attempt durability, replay, or recovery.

### Stream

Stream provides durable ordered append and replay for committed history. It is the Fitz recovery surface for clients that need rebuild, catch-up, auditability, or deterministic rereads from persisted offsets.
Clients resume from offsets they persist themselves; live Stream subscriptions are change notifications, not broker-managed replay cursors.

### KV

KV provides transactional storage for current authoritative state. It is the system of record for what a value is now within one resource scope, not a historical record of how that value changed over time.

### Queue

Queue provides competing-consumer work delivery with best-effort persistence, reservation, retry, redelivery, and optional dead-letter handling. It exists to manage work backlog and work lifecycle, not to expose durable history or live request-response semantics.

### RPC

RPC provides live request and response dispatch to currently registered workers. It uses explicit correlation and bounded pending state; it does not provide restart-safe buffering or replay.

### Lease

Lease provides single-broker ownership coordination with TTL expiry and process-local fencing tokens. It exists to make explicit ownership and contention decisions inside one running broker, not to provide durable lock recovery or cross-node consensus.

### Schedule

Schedule provides timing intent for future work without becoming workflow
orchestration or durable downstream delivery. In `memory` storage mode it is
explicitly best-effort and is not recovered after restart. In persistent local
mode, and in cloud mode after the configured local cloud commit barrier or
provider acknowledgement,
definitions and pending fire claims are recovered before schedule traffic is
accepted.

Five-field cron expressions are evaluated in UTC. A definition has no
per-schedule timezone, and daylight-saving transitions do not change its
cadence.

Each definition persists one delivery mode. `broadcast` attempts all live
matching registrations. `single` selects at most one accepted live handoff by
a per-concrete-route round-robin cursor. Strict whole-segment `*` and `**`
patterns are session-scoped and `RouteFamily`-isolated. The order of the
other registrations does not change when one leaves, and a new registration takes
over the turn of one that left. A registration that stays has a turn at least once
in every N occurrences, where N is the most registrations present at one of them.
The cursor and registrations are ephemeral; an occurrence advances even when there are no
matches or every live handoff is rejected. A cursor is discarded once no live
registration matches its concrete route, or once its schedule is cancelled.

The complete live-delivery behavior is:

| Mode | Subscribers at fire time | Result |
|---|---|---|
| `broadcast` | none | Deliver nothing, acknowledge the pending claim, and advance. |
| `broadcast` | one or more, all accepting | Attempt and hand off to every subscriber, then acknowledge and advance. |
| `broadcast` | mixed accepting and rejecting | Attempt every subscriber once; accepted handoffs remain delivered, rejected handoffs are not retried, then acknowledge and advance. |
| `broadcast` | one or more, all rejecting | Attempt every subscriber once, acknowledge the pending claim, and advance. |
| `single` | none | Deliver nothing, acknowledge the pending claim, and advance. |
| `single` | one accepting | Hand off once, advance the cursor past that subscriber, then acknowledge and advance. |
| `single` | multiple accepting | Hand off to the first candidate from the round-robin cursor, advance past it, then acknowledge and advance. |
| `single` | mixed accepting and rejecting | Try each candidate in rotation order until one accepts; make at most one accepted handoff, advance past it, then acknowledge and advance. |
| `single` | one or more, all rejecting | Try every candidate once, advance the cursor safely, acknowledge the pending claim, and advance. |

An accepted handoff means the in-process router accepted the notification; it
is not a consumer acknowledgement. Session disconnects remove candidates,
duplicate registrations from the same session for the same pattern are
idempotent, and candidates in another `RouteFamily` never participate.

An authenticated admin may explicitly trigger a schedule's stored payload
through the `runScheduleNow` operation. This is an ephemeral, best-effort live
handoff: it resolves the current definition inside the owning Schedule family
actor, changes no cron timing or durable counters, creates no pending claim,
and does not imply downstream job completion. A due occurrence may therefore
run independently immediately afterward.

These rules deliberately keep Schedule responsible only for *when* an
occurrence becomes due. Waiting for a subscriber would turn temporary absence
into a backlog and would require retry deadlines, cancellation and upsert rules,
restart recovery, and consumer acknowledgement semantics. Queue already owns
that work-lifecycle contract. Applications that use Queue for eventual processing
must regenerate work lost before persistence; a Schedule subscription does not
provide that recovery mechanism.

## 2. Primary Use Cases

### Notice

- live UI updates
- cache invalidation hints
- presence updates
- operational alerts
- state change notifications for connected clients
- live subscription fanout for current observers

### Stream

- event sourcing
- aggregate event streams with client-managed expected revisions
- general append-only history feeds
- audit logs
- rebuild read models
- analytics ingestion
- compliance history
- catch-up after disconnect
- backfill for derived systems

### KV

- configuration storage
- metadata storage
- authoritative current state
- current resource properties
- transactional key and value updates
- lookup of current truth for one resource scope

### Queue

- background jobs
- retries with bounded redelivery
- worker distribution
- delayed durable work
- dead-letter workflows
- backlog smoothing between producers and consumers

### RPC

- service execution
- request-response calls
- interactive operations
- worker dispatch that requires immediate answers
- bounded live task routing
- streaming responses for one live call

### Lease

- leader election inside one broker deployment unit
- distributed coordination at the client workflow layer
- ownership fencing
- singleton task ownership
- contention resolution for one logical owner
- guarded writes when the client wants explicit ownership first

### Schedule

- delayed jobs
- retries with delay when paired with Queue
- durable timers
- cron-style future triggers
- recurring task intent
- persisted time-based wakeups

## 3. Explicit Non-Responsibilities

### Notice must NOT:

- support replay
- support durability
- support backfill
- support recovery after disconnect
- become a stream
- become CDC history
- guarantee delivery after subscriber disconnect
- store broker-managed consumer positions

### Stream must NOT:

- become a queue
- become RPC
- become pub-sub for live awareness
- provide work distribution
- provide acknowledgements for mutable work lifecycle
- provide broker-managed consumer groups
- silently recover live writer sessions after disconnect

### KV must NOT:

- become CDC history
- become event replay
- become pub-sub
- become a queue
- become workflow storage
- imply cross-resource transactions
- imply durable recovery of open transactions

### Queue must NOT:

- become pub-sub
- become stream replay
- become RPC
- become event storage
- imply exactly-once delivery
- turn live inflight tokens into durable recovery handles
- hide work backlog as generic messaging

### RPC must NOT:

- become background job distribution
- become pub-sub
- become event streaming history
- become a queue replacement
- imply durable pending work
- use correlation ids as replay or dedup semantics
- silently retry timed-out or lost work

### Lease must NOT:

- become a lock abstraction for arbitrary KV rows
- become a queue ownership system
- become workflow orchestration state
- imply crash-safe or cross-restart fencing
- imply cross-node consensus
- accumulate durable waiter state

### Schedule must NOT:

- become workflow orchestration
- become a queue replacement
- become unreliable best-effort timers
- become cron replacement without durability guarantees
- imply durable downstream delivery
- replay every missed interval after downtime
- become execution history storage

## 4. Core Guarantees

### Shared live registration contract

KV, Queue, Notice, Stream, RPC, and Schedule registrations accept exact routes
or strict whole-segment `*` and `**` patterns, including wildcard realms. KV,
Queue, and Stream patterns must be capable of matching three segments; Schedule
patterns must be capable of matching four; Notice and RPC retain flexible
depth. Wrong schemes, empty segments, partial wildcard tokens, and impossible
depths are rejected before state mutation.

Stream defaults to 10,000 registrations per session, counting exact and
wildcard selectors together, with a shared broker byte budget. The other
domains retain at most 1,024 registrations per session, including up to 128
wildcards. After validation and authorization, a duplicate
`(session, original registration string)` reuses its ID and consumes no
additional capacity. Matching does not cross
`RouteFamily`; exact and wildcard registrations are equal candidates,
overlapping registrations stay independent, and notifications report the exact
concrete route.

Registration authorization covers the complete concrete-route match set. One
granted permission pattern must contain the requested registration pattern;
authorizing the literal wildcard-bearing string alone is insufficient.

Lease participates in this registration contract for observation only:
`SUBSCRIBE`, `UNSUBSCRIBE`, and `LIST` accept the same depth-three grammar and
share the per-session total and wildcard-registration quotas. Observation never
changes ownership. Lease `ACQUIRE`, `EXTEND`, and `RELEASE` remain exact-route
only and reject every wildcard, because those are the only operations that
grant, renew, or release a lease.

### Notice

Notice guarantees:

- live delivery attempts to subscriptions that are active when fanout is computed
- subscription isolation by RouteFamily and live subscription identity
- current-process fanout
- publish order for each subscriber, among the messages it receives
- one subscriber that stops reading does not cost other subscribers messages
- a publish that still waits for delivery when a subscription ends is not
  delivered to it
- duplicate subscribe registration does not create duplicate logical deliveries

A family whose delivery backlog is full refuses a publish for all its
subscribers, so a refused publish can be sent again without duplicates. See
[routing-design.md](routing-design.md#73-notice) for the bounds.

Notice does NOT guarantee:

- delivery to a subscriber whose mailbox stays full
- delivery while the subscriber's route family or the broker holds as many
  unwritten frames as it may, for example for several subscribers that stopped
  reading (see
  [resource limits](../operations/resource-limits.md#transport-byte-admission))
- delivery after disconnect
- durable delivery
- replay or backfill
- stable cross-subscriber ordering
- recovery of missed events

### Stream

Stream guarantees:

- ordered append within a resource
- durable committed history according to the explicit Buffered or Sync choice on COMMIT
- exact resource replay suitable for rebuilding client-owned aggregate state or projections
- replay from client-supplied offsets
- wildcard area and realm reads gated by committed watermarks
- a concrete three-segment route on every READ delivery item, including exact reads and filtered markers
- monotonic committed offsets and watermarks within a scope's lifetime; explicit
  destructive DROP resets the offsets of fully contained scopes
- committed history is readable after restart

Stream supports standalone destructive DROP of one resource, an area's
resources, or a realm's Stream resources, within one RouteFamily. One write
permission must cover the entire selected scope. DROP requires an explicit
Buffered or Sync persistence choice and rejects every overlapping live append
session, including an empty session owned by the caller.

Resource DROP resets that resource's offset. Area DROP also resets the area's
offset and watermark; realm DROP also resets the realm's offset and watermark.
Surviving enclosing scopes retain their counters, and family-global offsets
are never reset. Recreated resources start at resource offset zero. Old
checkpoints, expected revisions, and cursors for reset scopes are invalid after
DROP; the protocol adds no client-visible generation token or stale-revision
protection across this intentional destruction.

Namespace-contiguous rows and reset metadata are deleted atomically using Midge
range tombstones. A durable family-global cutoff prevents deleted records from
remaining visible through shared parent indexes or global replay. Every replay
path honors deletion before fetching a deleted payload. Reads already holding
an earlier storage snapshot may observe the earlier history. Later pages omit
deleted records and advance over the gaps; a captured watermark bounds replay
but does not retain records that have been deleted.

Payload reclamation is eventual. A restartable, bounded storage sweep uses
range deletes for deleted payload ranges and selectively rewrites shared pages
while preserving surviving records and positional offsets. Physical disk space
is reclaimed by Midge compaction. Each active sweep finishes its captured
frontier before a coalesced revisit handles newer deletions; additional DROP
requests must not continuously restart existing reclamation progress. Both
the active cursor and a pending revisit survive restart.
An empty current scope records its deletion fence without queuing a new sweep.
Reclamation and ordinary fragment compaction take fair turns; a failing DROP
slice must yield to ordinary maintenance. Deletion fences remain durable after
payload reclamation. Delayed commits, watermark retries, and fragment maintenance
must assert them so they cannot restore pre-DROP state after an indeterminate
outcome. A family-local DROP revision lets observability refresh after a late
deletion without rebuilding inventory after every cleanup slice.

DROP is idempotent for an empty scope. Live subscriptions remain registered.
Deferred dispatch checks the persisted resource cutoff before handing off a
notification. Frames already handed to transport may race deletion. DROP
does not enumerate per-resource deletion events. Clients reconcile through explicit
reads. Snapshot export omits deleted history, and reset destinations may accept
ordinary snapshot replay. The first DROP installs a persisted format marker
that prevents an older broker from ignoring deletion cutoffs and exposing old
history. Concurrent cold initialization must preserve that stronger marker.

Replay validates decoded fragments and checks blob integrity for examined
records, including records excluded by a discriminator filter. It does not
fetch blob payloads before the requested offset, after the item limit, or
beyond the visible watermark. Applying the byte limit can require hydrating
the next record to determine its wire cost. Unfiltered reads do not load
discriminator sidecars. Compacted parent fragments may be shared within a read;
this must preserve locator identity and direct-fragment corruption checks.

Stream does NOT guarantee:

- queue-style reservation or acknowledgement
- broker-managed consumer positions
- command idempotency or duplicate suppression
- server-owned event schemas
- replay through live subscriptions or durable subscription recovery
- durable live subscription recovery
- recovery of abandoned append sessions
- multi-node sequencing guarantees beyond the current broker contract

### KV

KV guarantees:

- transaction correctness inside one resource scope
- committed current-state persistence according to the explicit Buffered or Sync choice on COMMIT
- BEGIN selects scope and transaction mode without choosing persistence
- rollback discards uncommitted mutations
- stale or invalid transaction handles do not mutate committed state
- RouteFamily isolation for committed values
- standalone DROP of one resource, an area's resources, or a realm's KV resources,
  confined to one RouteFamily and authorized over the entire selected scope
- atomic deletion of selected current values and inventory metadata according
  to DROP's explicit Buffered or Sync choice, without enumerating stored rows
- rejection of DROP while any overlapping read-write transaction remains active,
  including the caller's own transaction; existing read-only snapshots remain valid

DROP is idempotent for an empty scope and does not prevent later writes from
recreating resources. It keeps live subscriptions registered and does not
enumerate per-resource change notifications. Clients must reconcile cached
state explicitly after DROP. Deletion becomes visible at its commit boundary;
storage compaction reclaims physical bytes later. This is a namespace deletion
primitive, not general cross-resource transaction or workflow support.

Inventory refresh and DROP coordinate within one RouteFamily. Their registry
lookup, family-lock wait, and write admission use one bounded pre-submission
budget; storage work for one family must not hold a shared cross-family
inventory lock. A coordination timeout must not submit the deletion or proceed
without protecting the inventory refresh boundary.

An indeterminate DROP response does not establish whether its admitted
tombstones have applied. Inventory refreshes and companion estimate updates
must therefore keep one read-write snapshot from their metadata read (and any
row scan) through commit, asserting the original metadata key in that same
transaction. Storage rejects an intervening point mutation or covering range
deletion, including deletion of an initially absent key. A stale estimate must
conflict rather than recreate dropped inventory after a delayed application.
Companion updates skip metadata already removed by DROP; a fresh admin read can
reconcile the current state without retrying the deletion.
Every mutating KV COMMIT stages its incomplete inventory marker atomically
with its values, even if the marker was already incomplete in its snapshot.
Newer committed data therefore remains discoverable if an earlier indeterminate
DROP applies between the new transaction's snapshot and commit.

KV does NOT guarantee:

- event history
- replay
- cross-resource atomicity
- durable restoration of open transactions
- broker-managed change feeds

### Queue

Queue guarantees:

- best-effort persistence of backlog, independently of local or cloud durability settings
- at-least-once delivery of retained work; crash loss can remove accepted work or resurrect ACKed work
- exclusive live reservation per active inflight token
- retry and redelivery after inflight expiry
- optional dead-letter transition when retry policy is exhausted
- Queue mutations skip WAL and are flushed in the background; the
  `FITZ_QUEUE_LOSS_WINDOW_MS` interval is a target, not a durability deadline
- incomplete split message remnants are discarded on startup with best-effort
  writes and affected indexes are rebuilt; other malformed authoritative state
  fails closed. Repair can repeat after another crash

Queue does NOT guarantee:

- exactly-once delivery
- strict global FIFO under competing consumers
- durable continuation of live lease ownership after restart
- stream-style immutable replay
- continuity of unpersisted message ID reservations across crashes
- live request-response semantics

### RPC

RPC guarantees:

- request correlation for one live call
- dispatch to one live worker when capacity exists
- bounded pending queues with explicit backpressure
- FIFO pending order within one route
- explicit timeout behavior
- in-order chunk sequencing for one streaming response
- worker registrations declare explicit `max_concurrent` credit in the range `1..=1024`
- worker registrations accept strict whole-segment `*` and `**` patterns; calls remain concrete
- registration credit is shared across every concrete route matched by that registration
- exact and wildcard registrations are equal candidates; overlapping registrations remain distinct
- at most 1,024 RPC worker registrations are retained per session, including
  exact and wildcard registrations; the wildcard subset is capped at 128
- queued concrete routes rotate fairly when they share wildcard registration credit
- per-concrete-route dispatch state is removed when no call is queued or pending
- successful request submission does not produce an immediate success frame
- negotiated workers receive cooperative cancellation and remaining-budget controls
- after cancellation wins actor ordering, dispatched worker credit stays
  reserved until handler cleanup acknowledgment or worker-session cleanup;
  a terminal response or unregistration does not prove handler cleanup

RPC does NOT guarantee:

- durable pending requests
- worker survival after dispatch
- retries after timeout or worker loss
- replayable response history
- queue-like backlog across restart
- remote cancellation without worker capability negotiation
- side-effect rollback or automatic retry safety after cancellation

### Lease

Lease guarantees:

- one live holder per lease identity in the running broker
- exact-route live watches, plus patterned `SUBSCRIBE`/`UNSUBSCRIBE`/`LIST`
  observation over the same depth-three grammar as other wildcard-capable
  domains; only exact `ACQUIRE`/`EXTEND`/`RELEASE` can change ownership
- fencing tokens that are monotonic within the local broker lifetime
- explicit held, waiting, renewed, released, and expired outcomes
- eventual reacquisition after expiry or release
- explicit waiter ordering inside the local actor contract

Lease does NOT guarantee:

- crash-safe lock recovery
- cross-restart token monotonicity
- cluster consensus
- durable wait queues
- KV or Queue correctness by implication

### Schedule

Schedule guarantees:

- persistent-mode schedule definitions survive restart after their configured
  acknowledgement boundary
- execution does not occur before due time, which is an exact UTC minute
- overdue schedules normalize forward rather than replaying every missed interval
- a wall clock that steps back by at most five minutes across a restart does not
  repeat an occurrence, and a fire time stored while the clock ran further ahead
  moves back to the next cron time at the next start
- persistent-mode pending fire claims survive broker restart until acknowledged,
  explicitly cancelled, or explicitly deleted
- cancel and upsert produce one durable definition outcome per route
- persisted schedules are preloaded on broker start before schedule traffic is required

Storage acknowledgement is explicit: memory mode uses best-effort writes and
does not promise recovery; local mode waits for local sync; background-cloud
mode completes at the local cloud commit barrier while provider upload continues
asynchronously; strict-cloud mode waits for provider acknowledgement. Pending claims have no
age-based expiry or cleanup path.

Schedule does NOT guarantee:

- durable subscriber delivery
- replay of every missed run after downtime
- workflow orchestration semantics
- durable execution history by itself
- queue-style work reservation or acknowledgement
- recovery guarantees in memory mode

## 5. Domain Interaction Rules

### Notice + Stream

- Notice may tell clients that new Stream data exists.
- Notice must not attempt replay, backfill, or recovery.
- Stream is authoritative for rebuild, catch-up, and historical rereads.

### KV + Notice

- KV-backed applications may emit lightweight invalidation or change hints through Notice.
- Notice fanout does not make KV changes durable as events.
- If durable change history matters, the application must also write to Stream.

### KV + Stream

- KV is authoritative for current state.
- Stream may record how that state changed.
- KV must not depend on Stream being present to remain authoritative.
- Stream must not be treated as a substitute for current-value lookup.

### Queue + Schedule

- Schedule may enqueue work into Queue when due.
- Schedule must not execute work directly as if it were a worker runtime.
- Queue remains authoritative for reservation, retry, acknowledgement, and dead-letter handling.

### Queue + RPC

- Queue distributes work with unconditional best-effort persistence.
- RPC executes work that a live worker must answer now.
- Queue must not become RPC with hidden backlog.
- RPC must not become a durable retry system.

### Queue + Notice

- Notice may publish queue availability hints or operational signals.
- Notice hints do not change queue durability or lease state.
- Queue remains authoritative for actual work ownership and backlog.

### Lease + Queue

- Lease may coordinate which worker group is allowed to consume or manage a queue.
- Queue must not depend on Lease correctness to preserve message durability.
- Queue visibility leases are not Lease-domain fencing tokens.

### Lease + KV

- Lease may guard a workflow that later writes to KV.
- Lease does not make KV transactions restart-safe or cross-resource atomic.
- KV remains authoritative for state; Lease remains authoritative for current ownership.

### Schedule + Notice

- Schedule may emit live notifications when a schedule fires.
- Durable schedule state does not make Notice durable.
- Notice delivery failure does not erase the durable schedule definition.

### Schedule + Stream

- If execution history matters, schedule-triggered work should also write to Stream.
- Schedule owns timing intent, not durable historical record of every downstream effect.
- Stream is authoritative for audit and replay.

### Stream + RPC

- RPC may produce results that are also written to Stream if durable history is required.
- RPC streaming sequence numbers must not be treated as Stream offsets.
- Stream remains the only durable replay surface.

## 6. Domain Selection Guide

If you need:

- live notifications -> Notice
- durable history -> Stream
- state authority -> KV
- background work -> Queue
- service execution -> RPC
- coordination -> Lease
- future execution -> Schedule

If you need one of these, do NOT choose the adjacent domain:

- replay -> not Notice -> use Stream
- retries -> not RPC -> use Queue
- durable message history -> Stream; work delivery with best-effort persistence -> Queue
- current authoritative state -> not Stream -> use KV
- coordination or fencing -> not Queue -> use Lease
- durable future intent -> not Notice or RPC -> use Schedule
- immutable history -> not Queue -> use Stream
- live request-response -> not Queue -> use RPC

Quick decision rule:

- If the client asks what happened, use Stream.
- If the client asks what is true now, use KV.
- If the system asks who owns this now, use Lease.
- If the system asks who should work on this item, use Queue.
- If the caller asks who can answer this now, use RPC.
- If the system asks who is listening right now, use Notice.
- If the system asks when should this happen later, use Schedule.

## 7. Domain Complexity Budget

### Notice

Allowed complexity:

- route matching
- wildcard subscription indexing
- live fanout efficiency
- session cleanup correctness

Not allowed:

- persistence
- replay
- consumer position tracking
- durable subscriber recovery

### Stream

Allowed complexity:

- append sessions
- durable storage
- replay
- watermarks and offsets
- retention and ordering rules
- the D4 immutable-fragment promotion-frontier storage layout and explicit
  export/replay or reset errors for D3 and unmarked Stream rows

Not allowed:

- worker dispatch
- ack tracking
- queue reservation semantics
- broker-managed consumer groups that change the current contract

### KV

Allowed complexity:

- transaction boundaries
- committed reads and writes
- single-resource isolation
- write-policy clarity
- scoped namespace deletion with full-scope authorization and writer exclusion

Not allowed:

- history feeds
- event replay
- cross-resource workflow engines
- broker-restored transaction sessions

### Queue

Allowed complexity:

- reservation state
- retry logic
- visibility timeouts
- dead-letter handling
- fair competing-consumer behavior

Not allowed:

- replay logs
- pub-sub fanout
- interactive request-response semantics
- exactly-once illusions

### RPC

Allowed complexity:

- dispatch
- correlation
- bounded pending state
- timeout handling
- streaming chunk assembly for one response

Not allowed:

- retry queues
- durability
- event history
- background backlog management

### Lease

Allowed complexity:

- ownership state
- fencing tokens
- wait queues
- expiry and renewal rules

Not allowed:

- distributed consensus
- durable lock history
- queue semantics
- workflow orchestration state

### Schedule

Allowed complexity:

- persisted schedule definitions
- due-time computation
- pending fire claims
- boot-time preload
- overdue normalization rules

Not allowed:

- worker execution runtime
- durable downstream delivery
- execution history storage
- orchestration graphs

## 8. Future Feature Admission Rules

Place a new feature in the domain that owns its primary guarantee:

- if it requires replay -> Stream
- if it requires durable ordering of committed history -> Stream
- if it requires current authoritative state -> KV
- if it requires retries or backlog with best-effort persistence -> Queue
- if it requires live request execution -> RPC
- if it requires ownership or fencing -> Lease
- if it requires timing intent -> Schedule
- if it requires live awareness or ephemeral fanout -> Notice

Admit a feature only if it preserves the receiving domain's existing contract. A feature is a bad fit when it needs another domain's guarantee to make sense.

Reject features that:

- blur domain boundaries
- duplicate another domain's primary purpose
- require hidden cross-domain coupling
- add implicit guarantees that the domain does not already own
- turn ephemeral state into pseudo-durable state without saying so
- turn durable state into live coordination state without clear boundaries
- require the reviewer to explain them with "it is kind of like two domains at once"

Require architecture review when a proposal:

- adds replay to a non-Stream domain
- adds backlog durability to a non-Queue domain
- adds durable delivery claims to Notice or RPC
- adds queue-style reservation to Stream
- adds workflow or orchestration semantics to Schedule
- adds durable ownership claims to Lease
- adds history semantics to KV

## 9. Boundary Violation Warning Signs

Trigger architecture review immediately if any of these appear:

- Notice gains replay buffers, resume tokens, or missed-message recovery
- Stream gains worker reservation, ack, or redelivery semantics
- KV gains CDC or event-history obligations as a primary contract
- Queue gains pub-sub fanout or subscriber identity tracking
- Queue starts advertising exactly-once delivery
- RPC gains durable retries, restart-safe pending queues, or backlog recovery
- RPC sequence numbers start being described as replay cursors
- Lease tokens start being treated as durable or cross-cluster fencing guarantees
- Schedule starts promising orchestration, dependency graphs, or durable downstream delivery
- Schedule starts replaying all missed intervals by default
- Any domain starts depending on another domain's internal state instead of its explicit contract
- Docs start describing multiple domains with the same promise using different words

## 10. Fitz Domain Philosophy

Fitz domains are intentionally narrow.

Each domain solves one class of distributed systems problem.

Domains compose instead of merging.

Durable and ephemeral messaging remain separate.

Execution and storage remain separate.

Coordination is explicit.

Time is explicit.

Recovery belongs to Stream.

Work belongs to Queue.

Execution belongs to RPC.

State belongs to KV.

Coordination belongs to Lease.

Future work belongs to Schedule.

Live awareness belongs to Notice.

When Fitz adds features, it should add them by strengthening the right domain or by composing domains more clearly, never by letting one domain quietly absorb another. Boundary discipline is what keeps semantics stable, implementation choices aligned, and future maintenance affordable.
