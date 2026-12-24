# Migration Guide

This guide covers safe upgrades between Fitz releases.

## Waiting frames can use more memory

Check the memory limit of small brokers before upgrading. Frames that wait in TCP
and WebSocket sessions could hold 64 MiB in the whole broker. One stalled route
family or a few busy clients could use all of it, and then the broker closed
sessions that had done nothing wrong and refused new ones. The limits are now:

| Frames held by | Before | Now |
| --- | --- | --- |
| A session | 8 MiB, both directions together | 8 MiB for each direction |
| A route family | 64 MiB, shared by all families | 72 MiB |
| The broker | 64 MiB | 144 MiB, and up to 216 MiB with replies and RPC messages |

- **Plan 170 MiB more for the worst case.** With 1,000 connections, waiting frames
  can use 233 MiB, up from 64 MiB. With a single route family, 61 MiB more is
  enough, because its clients can hold at most 125 MiB (connections that never
  authenticate can add 19 MiB). A broker whose clients read their replies and whose
  domains keep up uses as little as before.
- **More clients can stop reading at the same time** before the broker refuses
  work. As before, each of them also costs a copy of what is being written to it:
  up to one message and 64 KiB. If your replies are large, allow for that on top of
  the 170 MiB.
- **If a broker has little memory**, raise the limit of its container by 170 MiB.
  Storage takes half of that limit by default, so set
  `FITZ_STORAGE_MEMORY_BUDGET_BYTES` to its present value at the same time. If the
  container cannot get more, lower that setting by 170 MiB instead. In cloud mode
  storage needs at least 256 MiB, so this works only from a limit of 852 MiB. A
  smaller container in cloud mode needs more memory. Otherwise it can run out of it
  when clients of several families stop reading while they have many requests in
  progress.
- **There is no new setting.** The 64 MiB could not be configured either.
  `FITZ_MAX_MESSAGE_BYTES` keeps its meaning, and a value above 4 MiB still raises
  these limits, as the table in
  [transport byte admission](resource-limits.md#transport-byte-admission) shows.
- **Clients can see BUSY (0005) where the broker used to close the connection**:
  when their requests do not fit, and when they send requests without reading the
  replies while their family is full. Nothing was applied, so they can repeat the
  request after a backoff.
- **The broker still closes a session whose reply finds no room.** That is a
  session with 8 MiB of unread replies, or one of a family that holds its whole
  part, which is 108 MiB if the other families hold little. Clients that stop
  reading and hold that much therefore still get healthy sessions of their own
  family closed, until they read again or disconnect. The broker does not end such
  connections by itself ([Fitz #773](https://github.com/cntryl/fitz/issues/773)).
  One such family no longer causes this in another one, unless that holds 54 MiB or
  more itself.
- **`fitz_transport_dropped_messages_total{domain="notice"}` is new.** It counts
  the publishes without an acknowledgement that did not fit. No metric counted
  them before.

## Metric formats and meanings changed

Review dashboards, alerts and admin API clients before upgrading:

- **Latency histograms are real Prometheus histograms.** `<name>{le="100ms"}`
  is now `<name>_bucket{le="100"}`, and `<name>_sum` is new. `le` is a number in
  the unit of the metric: milliseconds for `*_ms`, microseconds for `*_us`
  (the former `le="1ms"` of a `*_us` metric is `le="1000"`). `<name>_count` is
  unchanged. OTLP sends the same `le` values and the sum. A value between two
  bounds now counts under the upper one, also below a millisecond.
- **Each metric appears once.** Some counters were written twice on `/metrics`.
- **The KV key count is gone.** It was always zero, because the broker keeps no
  count of keys. This removes `fitz_kv_keys_total`, `keys_total` from the KV
  stats of the admin API and MCP, and the `keys` counter of the KV topology lane.
- **KV, Queue, RPC, Lease and Schedule gauges cover all route families.** KV,
  Queue and RPC used to show the family served last, so values can be higher.
  A failed family's counts leave the gauges.
- **`fitz_notice_publishes_total` counts each publish once** and no longer goes
  down when subscribers leave. A publish without a subscriber counts; a refused
  publish does not.
- **`publishes_per_second` of the Notice stats is the number of publishes in the
  last minute, divided by 60.** It used to be all Notice requests divided by the
  uptime.
- **The topology of one route family no longer shows broker totals.** Its
  `broker`, lane counters and lane states come from that family, and
  `unavailable_fields` lists what is counted for the whole broker only. Read
  `/api/v1/stats` or `/api/v1/topology` for the totals.

## KV transactions expire, and some KV error codes changed

Review KV clients and dashboards before upgrading:

- **Idle transactions end by themselves.** The broker rolls back a transaction,
  read-only ones included, that gets no request for 20 seconds. Until now, only
  another writer or the session's own next request ended it. A client that
  pauses longer within a transaction gets `1050` and must repeat it. Raise
  `FITZ_KV_IDLE_TRANSACTION_TTL_SECS` if your clients need longer pauses.
- **Malformed KV requests answer `1008` instead of `1002`.** Examples are a
  reserved SCAN option bit, an unknown COMMIT persistence value and trailing
  bytes. A bad route still answers `1002`, and a malformed BEGIN still closes the
  connection. A malformed DROP used to close it as well. It now answers `1008`,
  or `1002` when only its pattern is wrong.
- **A COMMIT that storage had no memory for answers `1057` instead of `1006`.**
  Nothing was applied, so the client can safely repeat the transaction. The
  broker now answers other requests while such a COMMIT waits.
- **Large COMMITs in parallel are refused more often.** The broker used to stop
  its whole route family until storage had taken each of them. Now those that do
  not fit answer `1057`. Clients that commit tens of MiB from several sessions at
  once must repeat such transactions after a backoff, or commit less at a time.
- **A write BEGIN or DROP can answer `1005`** while the outcome of an earlier
  write to the resource is unknown. Try again after a backoff.
- **DROP answers `1005` after half a second** without storage memory. It used to
  wait 30 seconds and answer `1006`.
- **SCAN pages can be larger than 64 KiB**, up to the negotiated message size.
- **`fitz_kv_commits_failed_total` no longer counts a COMMIT for an unknown
  transaction**, so dashboards show lower values. Those requests are counted by
  `fitz_kv_invalid_transaction_rejects_total` only.
- **`fitz_kv_transactions_active` now includes read-only transactions**, and so
  does `transactions_active` in admin statistics, lists and details. They used to
  count read-write transactions only, so expect higher values and adjust alerts.
  Contention diagnostics still count read-write transactions only.
- **KV admin lists answer 503** when the stored resources cannot be read. They
  used to be empty.

See [KV](../clients/spec/kv.md) for the full contract.

## Lease routes must start with `lease://`

The broker now refuses every Lease `route` or `pattern` that does not start with
exactly `lease://`. It used to accept a bare `realm/area/resource`, another
scheme, an extra leading `/`, and routes over 4,096 bytes. Update clients that
send one of those forms before upgrading. See the
[Lease route form](../clients/spec/lease.md) for the error codes.

## Malformed requests are answered instead of closing the connection

A request with a malformed route or payload now receives an error from its
domain, and the session stays open. Three requests still close the connection: a
malformed KV BEGIN, an RPC REQUEST without a complete UUID, and, on a broker that
requires authentication, a Notice PUBLISH that cannot be decoded. Update clients
that detect a malformed request by the closed connection.

Some codes changed for requests that the broker already answered:

| Request | Before | Now |
| --- | ---: | ---: |
| RPC call whose only fault is its route | 6008 | 6002 |
| Notice PUBLISH within 8 bytes of `max_message_bytes` | accepted, never delivered | 3008 |
| KV SUBSCRIBE or UNSUBSCRIBE that cannot be decoded | 1002 | 1003 |
| Queue SUBSCRIBE or UNSUBSCRIBE that cannot be decoded | 4008 | 4003 |
| Notice SUBSCRIBE that cannot be decoded | 3006 | 3008 |
| Stream SUBSCRIBE or UNSUBSCRIBE that cannot be decoded | 2006 | 2008 |

The broker no longer logs a warning for each of these requests. It counts them in
`fitz_ingress_malformed_requests_total`.

## Queue and KV patterns are authorized whole

On a broker that requires authentication, `kv://{realm}/**` and
`queue://{realm}/**` used to close the connection. They now work for a session
whose grant covers the whole pattern.

Queue SUBSCRIBE, UNSUBSCRIBE, and RESERVE patterns with more than three segments
used to be authorized by their first three only, so a grant for
`queue://acme/*/jobs` also allowed `queue://acme/**/jobs/secret`. Such a pattern
now needs a grant that covers all queues it matches, and answers 4001 without
one.

## RPC statistics count calls, not messages

`fitz_rpc_requests_total`, the RPC success total, and the RPC operation rate now
count one per call. They used to count every response chunk and registration as
well, so expect lower values, and adjust alerts that use them.

The outcome of a call is now counted when the call ends. It used to count as a
success as soon as the broker had accepted it. Check dashboards and alerts that
use these values:

| Metric | Change |
| --- | --- |
| `fitz_rpc_success_total`, `success_total` in the RPC stats | Lower. A call that times out, loses its worker, is cancelled, or is still running no longer counts. A call counts when it ends, not when it starts. |
| `fitz_rpc_failure_total`, `failure_total` in the RPC stats | Higher. Timeouts, lost workers, and calls that waited and were then refused now count, as do calls that a failed route family leaves behind or refuses. A stream that breaks off no longer counts as a success as well. |
| `fitz_rpc_requests_total`, `requests_total` in the RPC stats | Slightly higher. Calls that are refused before they reach the RPC domain now count, and count as failures: no permission, a full family queue, a failed or late route family, no room in the transport buffers, or too many open requests on the connection. |
| `fitz_rpc_latency_ms` | Higher. It covered only the time until a call was accepted. It now runs from the request to its final answer. |
| Average latency of a worker, and the latency buckets in the RPC stats | Slightly higher under load. It now includes the time that a call waits before its route family handles it. |
| `fitz_rpc_cancelled_total`, `cancelled_total` in the RPC stats | New. Calls whose caller cancelled them or disconnected. They are neither successes nor failures. |

An error rate that looked healthy during timeouts or worker losses will now show
them. Do not add `fitz_rpc_request_timeouts_total` to the failures, because they
contain it. See [RPC call outcomes](observability.md#rpc-call-outcomes) for what
each counter covers.

`fitz_rpc_request_timeouts_total` and `fitz_rpc_backpressure_rejects_total`, and
the same values in the RPC stats, now also count the calls that a stalled or full
route family did not take, so they can be higher. The second one also counts calls
that find no room in the transport buffers of their route family or the broker. A
call that is refused because its connection has too many open requests, or already
holds all the bytes that it may, raises neither.

In the topology, a call without permission or one that cannot be read no longer
marks the RPC lane as under pressure. Timeouts, missing capacity, calls without a
worker, lost workers and failed route families still do.

## Stream clients that follow an empty or caught-up stream

A READ that finds nothing now names the offset before `from_offset` as the last
examined one, so a client that resumes at the last offset plus one no longer
skips the next event. The wire layout is unchanged and clients need no update
before the broker is upgraded.

A read from offset 0 that finds nothing has no earlier offset to name. There the
client must keep the offset it asked for, or it skips the first event. Check
that every client follows these three rules:

- For an area, realm, or global selector, use only the offset of that axis. When
  the page has none, keep the requested offset. Never use another field instead:
  `last_resource_offset` is 0 on these pages.
- For an exact resource, keep the requested offset when the page has no
  `last_area_offset`. `last_resource_offset` is always present and is 0 for a
  resource that is still empty.
- For a global selector, send `cursor_fingerprint` and `captured_watermark` back
  only after a page with `has_more=true`. A page with `has_more=false` ends the
  read, and the next READ omits both. With them it stays at the old watermark and
  never returns a later event.

The broker now leaves both fields out of the last page of a global read. A client
that sends back whatever the last page had, such as the TypeScript and Go
libraries, used to stop receiving events on a global selector once it had caught
up. It works with this broker without an update. A client that still talks to
brokers through 0.5.4 must drop the fields itself. A follow that caught up on such
a broker still holds them: its first READ after the upgrade answers `2008`, as
after any restart of that broker, and it must start again at its next offset
without them.

See the [client replay
contract](../clients/spec/stream.md#client-replay-and-follow-contract).

## Stream writes need a three-segment route

BEGIN now accepts only `stream://realm/area/resource` and answers `2002` for a
longer route or one without `stream://`. LAST answers `2003` for them, like READ.
Both used to drop further segments, so `stream://acme/orders/2026/east` was stored in
`stream://acme/orders/2026`. That history stays where it is. Before upgrading,
change producers that send a longer route, such as one that ends in `/append`,
to the three segments that hold their events.

## Stream request errors that used to answer `2006`

A COMMIT without events, a COMMIT with an invalid mode, and an APPEND over the
batch limit now answer `2008`. So does an APPEND, COMMIT, or ROLLBACK that cannot
be decoded, and a global READ whose continuation fields belong to another read or
to a broker that has restarted. BEGIN on a selector answers `2002`. READ on a
route with more than three segments or without `stream://` answers `2003`.
GET_METADATA also answers `2003` for these routes, where it used to answer
`2002`. Nothing was applied in these cases. Clients that match on the old codes
need an update. Storage failures still answer `2006`.

## Schedule changes

- CREATE and CREATE_BATCH refuse a `*` inside a route segment, such as `us*rs`,
  with 7053 `INVALID_TARGET`. Older brokers stored it as part of the name.
  Schedules that have one keep working and can be cancelled, and sending one
  again unchanged succeeds. To change it, cancel it and create it under a route
  without `*`. A batch that changes one is refused as a whole.
- LIST with a `limit` above 1000 now answers 7008 `BAD_REQUEST`, as documented.
  It used to answer 7052 `DEFINITION_LIMIT`, which is now reserved.
- CREATE counts the exact size of the LIST page a definition needs. Definitions
  with a route over about 110 bytes can now be refused slightly below the old
  size limit, and those with shorter routes accepted slightly above it. Stored
  definitions stay valid, and sending one again unchanged is accepted.
- The first start moves stored fire times that are a few milliseconds off onto
  their minute. No client or operator action is needed.
- Subscribers of a `single` schedule that stay connected keep their turns when
  others disconnect or reconnect. The order of turns can differ from that of older
  brokers.
- In cloud mode, many large schedules that are due at once now fire. Older
  brokers could retry them forever and fire nothing else in their family.
- If the start fails with `missing schedule body row`, see [Repair damaged
  Schedule definitions](operations-runbook.md#repair-damaged-schedule-definitions).
- The `fitz` program now rejects arguments it does not know instead of ignoring
  them and starting the broker.

## Admin path names

- Admin reads and mutations decode each name in a path once. Encode names as
  path segments: a space is `%20`, and `+` means a plus sign.
- A malformed escape, invalid UTF-8, an encoded slash, or a control character
  answers 400.
- Schedule run-now keeps status 400 for the first three, with new messages that
  are the same for every domain: `Admin path segment contains an encoded slash`,
  `Admin path contains invalid percent encoding`, and `Admin path contains
  invalid UTF-8`.

## Lease holders in admin views

Admin views of a held lease used to give the broker's combined owner string,
such as `session:1:worker-1`. They now give its two parts:

| Value | Before | Now |
| ----- | ------ | --- |
| `owner_id` | `session:1:worker-1` | `worker-1` |
| `owner_session_id` | `session:1:worker-1` | `1` |

A holder that sent an empty owner id has `owner_id` `""` and `owner_session_id`
`1`. This applies to `/lease/search`, where a waiter's `owner_id` changes in the
same way. The Lease wire protocol is unchanged: QUERY still answers the
combined string.

In dashboards and scripts:

- Read `owner_id` and `owner_session_id` as they are, and stop splitting either
  one on `:`. To rebuild the old string, join `session:`, `owner_session_id`,
  and, when `owner_id` is not empty, `:` and `owner_id`.
- Change `owner` filters. `owner` matches a substring of the owner id or of the
  session id, so `session:1` and `session:1:worker-1` now match nothing. Pass
  `worker-1`, or `1` for a session. Because `1` also matches session `12` and
  owner `worker-1`, compare `owner_session_id` for an exact session.

## Admin search matches route prefixes

`GET /api/v1/search` used to match text anywhere in a sample of at most 100 rows
of each kind. It now searches all resource names from their start, as
[Admin Search](../admin/api/sessions-status-safety.md#admin-search) describes.

- Put the path in `q`, such as `prod/orders/order-001`. A single word is the
  start of a realm name, or of a session id, subject or identity value.
- Results are names: `kind` is `realm`, `area`, `resource`, `operation` or
  `session`. Transactions, messages, workers, pending calls, subscriptions and
  watermarks are no longer results of `q`. Send an id as `id` instead, which
  matches it exactly.
- `limit` applies to each domain. `total` is the number of results returned.
- An unknown `domain` answers 400.

A search no longer matches inside a name: `order` finds no resource called
`new-order`. Type the start of a segment instead. Resources in the
results also carry no health: their `health` field is null, and none is reported
as `stale`. Sessions keep `live`.

## Midge 0.11.0 to 0.11.2

Stop the old broker cleanly and start the updated broker with the same storage
configuration. This update keeps [database FORMAT 9 and the Fitz row
encodings](../development/format-compatibility.md#midge-0112). Existing 0.11.0
stores need no data conversion.

## 0.4.0 to 0.5.0

Upgrade the broker with your existing Wire 3 SDKs. CONNECT negotiation,
capabilities, and the payloads for existing operations stay the same on TCP
and WebSocket. Clients can continue using those operations without a code or
configuration change. The new [KV DROP](../clients/spec/kv.md#drop-request)
and [Stream DROP](../clients/spec/stream-drop.md) requests are optional.

If you use JWT authentication, configure a nonempty HMAC secret for HS256.
The broker rejects tokens that declare unsupported critical JOSE header
extensions. A JWKS refresh containing an empty HMAC key fails and the broker
keeps its previously cached keys until their TTL expires.

Before upgrading, preserve a verified store snapshot. The broker reads existing
D4 Stream families. The first successful Stream DROP in a family writes a D5
marker. To roll back after that point, stop the broker and restore the matching
pre-DROP store with 0.4.0. Restoring that snapshot also rolls back later writes.
After a DROP, discard checkpoints, revisions, and cursors for scopes whose
offsets reset. Family-global offsets retain their numbering.

Rust applications embedding the broker crate may need source changes for new
enum variants and route extractors that now return `Cow<str>`. This applies
to in-process Rust callers. Network SDKs continue to use Wire 3.

## Wire 3 coordinated cutover

Wire 3 is the planned final wire compatibility cutover. Issue #508 records the
deployed SDK cohort as Fitz 0.1.0 / Wire 1; Wire 2 was released later but has
not become that deployed baseline. Wire 3 retains the fixed header, message
IDs, correlation behavior, and existing domain core payloads, and adds the
extensible payload envelope. It has no Wire 1 or Wire 2 fallback codec.

**Cut over as one coordinated release.** Build and qualify the broker plus
Rust, .NET, TypeScript, Go, and Python SDKs against the shared Wire 3 vectors
and full conformance suite. Record their exact immutable versions, validate
the full performance acceptance, and schedule a bounded maintenance
replacement. Do not connect a Wire 1 or Wire 2 client to the Wire 3 broker, or
operate a mixed-generation fleet. Unsupported CONNECT ranges receive
`VERSION_MISMATCH` (0050) in `CONNECT_REJECTED` before close.

**Rollback the broker and all five SDK lines together.** Disconnect ends the
ephemeral session, so clients reauthenticate and rebuild subscriptions and
worker registrations. This wire migration does not authorize a storage format
change; review any stored-data migration separately and restore the matching
broker and data snapshot when rolling back a storage change.

See the [Wire 3 client contract](../clients/spec/wire-routing-3.md),
[format compatibility ledger](../development/format-compatibility.md),
[release policy](../development/release-policy.md), and
[release checklist](release-checklist.md).

## 0.4.0: coordinated Wire 3 broker and SDK cutover

The Fitz 0.4.0 source accepts only Wire 3 and cannot serve Wire 1 or Wire 2
clients. Use the coordinated [Wire 3 cutover](#wire-3-coordinated-cutover),
including exact broker-and-SDK qualification and paired rollback. The package
version alone does not certify a compatible release set.

It does not add a Fitz domain-data format change. It updates the embedded
Midge engine from 0.5.0 to 0.5.2; Midge 0.5.2 retains the 0.5.0 and 0.5.1
persisted formats. The existing Midge 0.5 migration from FORMAT 8 or earlier
cloud metadata still applies.

Before upgrading, preserve a verified copy of the database or cloud prefix.
For rollback, restore that copy with the matching broker unless the exact
target engine has been qualified against data written by the candidate. See
[Midge 0.5 storage formats](../development/format-compatibility.md#midge-05-storage-formats).

## 0.3.0: wire format 2 (breaking, flag day)

Fitz 0.3.0 speaks only wire format 2. There is no negotiation with wire format
1 clients: a 0.3.0 broker
cannot serve a 0.2.x SDK, and a 0.2.x broker cannot serve a 2.0 SDK. The
client-facing contract is in `docs/clients/`, and the code table is
[error-codes.md](../clients/spec/error-codes.md).

What every client sees change:

- One fixed 15-byte message header with a mandatory `u64` correlation and a
  `u32` length. TLV records, `CORRELATE`, `CORRELATED`, `SERVER_HELLO`, and
  `SESSION_METADATA` are gone; the 64 KiB value cap is gone.
- `CONNECT` is structured and is always answered by `HELLO` or
  `CONNECT_REJECTED`. `GOAWAY` announces a planned drain with its grace.
- Every error is `[1][u16 code][u8 class][u8 effect][string message]`, and
  every code is renumbered: shared slots `x001`..`x010` per domain, domain
  codes from `x050`. The old-to-new mapping is in `error-codes.md`.
- Per-verb layout changes: Schedule `LIST` takes the cursor form (`LIST_V2`
  retired), KV SCAN ends with an options byte, RPC registrations end with a
  flags byte and requests with a budget presence byte, Notice `PUBLISH`
  honors `ACK_REQUESTED`.

**Upgrade order.** Publish and qualify the 2.0 line of every supported SDK
(.NET, TypeScript, Go, Python, Rust) before cutover. Drain and stop the old
broker and consumers, then activate the 0.3.0 broker and 2.0 consumers together.
Mixed versions are prohibited: neither SDK line can connect to the other
broker generation. Consumers reconnect to the new broker using their 2.0 SDK.

**Rollback.** Roll back the broker and the SDKs together; the same
prohibition applies in reverse. The wire change touches no persisted data.
Storage changes that ship in the same release carry their own migration notes.

**Configuration.** `FITZ_MAX_MESSAGE_BYTES` (default 1 MiB) is now the one
message limit: the transport frame bound, the outbound framing bound, and the
`max_message_bytes` every client reads from `HELLO`. It includes the 15-byte
header; the supported range is 524,288 to 4,294,967,295 bytes. Stream APPEND
accepts at most 400 KiB (409,600 bytes) of body plus metadata, increased from
61,247 bytes. The 512 KiB message minimum reserves space to replay that event
with the largest valid route and response metadata. Update SDK event-size
validation accordingly. Stream READ pagination uses the configured message
budget. These size changes do not change the persisted event encoding.
Queue admission reserves enough space for routed reserve metadata and both reserve forms
obey this configured budget. `HELLO.max_in_flight` is a per-connection bound
through terminal completion; excess requests return protocol BUSY 0005,
NOT_APPLIED, while the connection stays open. Smaller domain limits still
apply (for example, 16 parked Queue reserves).

**Retry policy.** RPC 6050 WORKER_NOT_FOUND is INDETERMINATE: a dispatched
worker may have applied the operation before disconnecting. Retry only when
the application knows the work is idempotent or verifies its outcome.

**Rust embedding API.** The unused `QueueError` and `LeaseError` enums were
removed. Use domain response types and the catalog-backed constants in
`protocol::error_codes`; the removed numeric enums contained wire-1 codes.

Parsed `CronSchedule` values are immutable. Replace direct reads of `minute`,
`hour`, `day_of_month`, `month`, and `day_of_week` with their read-only methods
(for example, `schedule.day_of_week()`). Parse a new expression to change a
schedule. Direct field mutation previously changed only part of the compiled
state and could calculate the wrong next occurrence. Both
`domains::schedule::CronSchedule` and the existing
`domains::schedule::protocol::CronSchedule` path remain available; route parsing
and clock compatibility re-exports also remain available.

`ScheduleDef` is no longer exported from the Schedule root or protocol module.
It represents actor-local caches, monotonic timing and LIST bookkeeping, and
is now internal to the actor. Use `ScheduleCreateEntry` for creation input and
`ScheduleListEntry` for list data; embedded applications needing their own
runtime cache should own that model. These are intentional Rust source changes
and do not change the wire or persisted Schedule formats.

`CronSchedule::next_fire_time`, `try_next_fire_time`, `next_fire_time_with_clock`
and `try_next_fire_time_with_clock` were replaced by
`next_fire_ms(after_epoch_ms)`, which takes and returns milliseconds since the
UNIX epoch. Converting through `Instant` could put a fire time a millisecond off
its minute. `ScheduleListEntry::route` and `cron` are now `Arc<str>`, and
`ScheduleFailureCategory::Limit` was removed because no request answers 7052.

## Midge 0.5.0

Fitz 0.3.0 embeds the published `cntryl-midge` 0.5.0 package. It writes
database FORMAT 9 and SST V5, and uses cloud metadata layout v2, lease v4,
and initialization sentinel v3. The cloud WAL publication catalog remains
v3, but this does not make a 0.4.x cloud prefix compatible. A 0.5.0 engine
rejects the old local format and cloud metadata; there is no in-place upgrade.
An attempted local open can still update writer-lease metadata before it
reports the format error, so perform compatibility checks on a copy.

1. Quiesce all writers and export the required logical application data with
   the old broker or its matching Midge version while it can still read the
   store. Preserve column-family definitions and the application metadata
   needed to reconstruct expiration. Midge's public scans do not expose raw
   TTL timestamps, so explicitly decide how to handle already-expired values.
2. Complete shutdown and preserve a verified copy of the entire original
   database or cloud prefix, independently of the cache, with the matching
   old broker image. Keep this copy for rollback.
3. Import or replay into a new empty database or cloud prefix and a fresh
   cache. Do not copy FORMAT markers, WAL, SST, lease, or metadata files from
   the old store. Fitz does not ship a general export/import tool. A raw row
   import is insufficient when Fitz domain row formats have also changed;
   see the Stream and single-generation format sections in this guide. Replay
   creates new Stream records and does not preserve their original offsets or
   timestamps. Rebuild or reconcile application state and expiration as needed.
4. Qualify the resulting data, reads, writes, TTL behavior, clean shutdown,
   restart, and cloud recovery after complete cache loss before cutover.
   Queue persistence remains best effort; unpersisted backlog and ephemeral
   session, subscription, lease, and inflight state are not recovered.

Rollback requires the preserved 0.4.x store or prefix and matching old broker;
the old binary cannot open the new store. Writes accepted after cutover need
separate reconciliation. Never rewrite format markers. Cloud mode reserves a
quarter of a local storage budget of at least 32 MiB for the SST range cache,
leaving three quarters for WAL, spill, flush, and staging admission; qualify
resource limits for the deployment. See the [Midge 0.5.0 migration guide](https://github.com/cntryl/midge/blob/v0.5.0/docs/operations/migration-guide.md)
and [release notes](https://github.com/cntryl/midge/releases/tag/v0.5.0).

## Midge 0.4.1

The previous Fitz release uses the published crates.io `cntryl-midge` 0.4.1 package. This patch
fixes cloud catalog memory admission during recovery, publication, retirement,
and salvage. Relative to 0.4.0, FORMAT 8, SST V4, catalog v3, lease metadata v3,
and Fitz row encodings are unchanged; this patch alone requires no logical
export/import.

Stop writers, complete orderly shutdown, preserve a verified store and cloud
prefix copy, and qualify reads, writes, shutdown, and recovery with the new
broker at the deployment's actual resource limits. Include complete local-cache
loss for cloud storage. Rollback to a 0.4.0 broker is format-compatible after
clean shutdown, but restores the catalog admission defects and is unsuitable
for affected stores. Pre-0.4 stores still require the logical migration below;
never open the deployed Fitz 0.1.0 prefix directly with the new broker.

## Midge 0.4.0

The official crates.io `cntryl-midge` 0.4.0 release replaced
the 0.3.3 Git pin and introduced database FORMAT 8, SST V4, cloud WAL catalog v3,
and cloud lease metadata version 3. Existing FORMAT 1–7 databases and older
cloud catalogs are rejected; there is no in-place format migration.

Stop writers, preserve the original database and cloud prefix, and export
logical data with the previous broker while it can still read that data.
Preserve application metadata needed to reconstruct TTL expiration. Import
into a fresh database or cloud prefix using the new broker; do not copy old
WAL, lease, catalog, or metadata files into it. Qualify reads, writes, shutdown,
and restart recovery before cutover, including fresh-cache recovery for cloud
storage. Rollback requires the preserved original store and previous broker;
post-export writes require separate reconciliation.

An unknown commit outcome is a terminal storage error: the write may have
committed despite a failed acknowledgement. Reconcile after recovery instead
of blindly retrying. See the [Midge 0.4.0 migration guide](https://github.com/cntryl/midge/blob/v0.4.0/docs/operations/migration-guide.md#032-to-040).

## Midge 0.3.2 to 0.3.3

The previous Fitz development version embedded `cntryl-midge` 0.3.3, pinned to git rev
`d5bcb607b75b1fa5cf5e4f4f910d7e49f9ebe12b` because 0.3.3 is not yet tagged or
published. Relative to 0.3.2, Midge FORMAT 4, SST V4, cloud control formats,
and Fitz row encodings are unchanged, so no logical export/import is required.
Use the same stop, preserve, and qualify-a-copy procedure as the 0.3.1 to 0.3.2
update below.

0.3.3 fixes a false absence on point and bounded prefix reads after SST
publication when a duplicate SST successor boundary spans many retained
versions; Stream epoch reads under Fast Queue pressure could observe it.
Rollback to a 0.3.2 broker can read the same format but restores that defect.

## Midge 0.3.1 to 0.3.2

Relative to 0.3.1, Midge FORMAT 4,
SST V4, cloud control formats, and Fitz row encodings are unchanged. This
dependency update requires no logical export/import for an otherwise compatible
Fitz store. Stop writes, complete broker shutdown, preserve a verified database
and cloud-prefix copy, and qualify reads, writes, and recovery on a separate
copy before cutover; cloud qualification should also cover local-cache loss.

Cloud transactions and active iterators now return `MidgeError::Fenced` after
lease loss, including reads. Fitz propagates storage failures; an operator must
restore healthy writer authority rather than treat those failures as successful
reads or safe mutation retries. The new optional Midge startup timeout is not
enabled by this dependency update.

Rollback uses the preserved pre-upgrade copy with the previous broker image.
Writes after that copy require separate reconciliation, and rollback restores
the Midge defects fixed in 0.3.2. Salvage-mutated stores are excluded from this
rollback procedure. See the [Midge migration guide](https://github.com/cntryl/midge/blob/v0.3.2/docs/operations/migration-guide.md#031-to-032).

## Breaking: Midge 0.3 cloud storage metadata

**A cloud-mode broker (`FITZ_STORAGE_MODE=cloud`) cannot open a storage prefix
written by a broker using Midge 0.2.0.** The Midge 0.3 release line
commits provider-backed control metadata as immutable generations under a
version 2 lease descriptor and DDL registry, and it rejects the legacy lease and
mutable metadata that earlier Fitz releases (Midge 0.2.0) wrote. The broker
fails to start against an old prefix; nothing is migrated in place.

`local` and `memory` storage modes are unaffected: the local on-disk format
(Midge FORMAT 4, SST V4) is unchanged. Still preserve a verified copy of
`FITZ_STORAGE_PATH` before upgrading.

**Required procedure for cloud mode:**

1. Drain the old broker (SIGTERM or `POST /api/v1/runtime/drain`) and let it
   finish shutdown so it releases the Midge writer lease.
2. Preserve the entire original `FITZ_STORAGE_PREFIX` and its
   `FITZ_STORAGE_CACHE_PATH`. They are the only rollback path.
3. Choose one path:
   - **Logical migration.** While Midge 0.2.0 (the old broker's engine) can
     still read the prefix, export every route-family column family's
     key/value contents through Midge's public API. Then create a new empty
     prefix and a fresh local cache with the new broker's Midge 0.3.2 and
     import. Fitz does not ship an export/import tool. Public scans do not
     return expiration timestamps, and Stream rows carry retention TTLs, so an
     importer must recompute each Stream row's remaining TTL from its creation
     time and the configured retention.
   - **Fresh start.** Point the new broker at a new, empty `FITZ_STORAGE_PREFIX`
     and a fresh `FITZ_STORAGE_CACHE_PATH`, then replay or rebuild state from
     your own source of truth. Undelivered Queue messages, Stream history, KV
     state, and Schedule definitions in the old prefix are not carried over.
4. Never copy the old lease, DDL registry, WAL, or metadata objects into the
   new prefix, and never let an old broker open the new prefix.
5. Before switching clients, verify reads, writes, restart recovery, and
   recovery after local-cache loss against the new prefix.

**Rollback:** stop the new broker and return to the preserved original prefix
and cache with the previous broker image. Writes accepted after cutover exist
only in the new prefix and need application-level reconciliation.

See [../development/format-compatibility.md](../development/format-compatibility.md)
for the format detail.

## Historical (wire format 1): Stream error envelope generation 2

Superseded by wire format 2 in 0.3.0, where every Stream error uses the common envelope.

Stream BEGIN, APPEND, COMMIT, ROLLBACK, LAST, GET_METADATA, SUBSCRIBE, and
UNSUBSCRIBE errors now use `[u8 2][u32 BE domain_code][u32 BE message_length][UTF-8 message]`.
READ retains its coded status-1 envelope. Success and notification layouts and
persisted data are unchanged by this error-envelope change.

Deploy updated .NET, TypeScript, Go, Python, and Rust SDKs before the broker.
Updated clients decode both generations; legacy non-READ status-1 errors have
no structured code. Old SDKs cannot decode generation 2, so the broker upgrade
must wait until all consumers have migrated. Roll back the broker first while
keeping the dual-generation clients. No capability negotiation was performed for
this change.

## Historical (wire format 1): Frame-level request correlation

Superseded by wire format 2 in 0.3.0, where every request carries a header correlation.

Adds control message types `CORRELATE` (2), `CORRELATED` (3), and
`SERVER_HELLO` (4). No existing domain payload changes.

**Deploy the broker first**, the opposite order to the error-envelope change
above. The broker echoes a correlation only when the request carried one, so an
un-upgraded SDK sees a byte-identical stream, and `SERVER_HELLO` is safely
ignored by every shipping SDK. Roll SDKs afterwards in any order.

Operationally this closes a live defect: before it, an SDK that pipelined
requests of the same message type could receive another caller's response,
because a long-polling Queue `RESERVE` is answered after a later `RESERVE` that
completed immediately. Until an SDK is upgraded it must keep one in-flight
request per message type.

Broker rollback is safe at any point; correlated clients fall back to the
one-at-a-time path on reconnect. No persisted data is affected.

## Historical (wire format 1): Client-reported session service names

Superseded by wire format 2 in 0.3.0, where `CONNECT` carries the service name.

The broker advertises `CAP_SESSION_METADATA` in `SERVER_HELLO`. A client that
has a configured service name may send `SESSION_METADATA` (5) after seeing that
capability. Older clients ignore `SERVER_HELLO`; newer clients omit the message
when connecting to an older broker. The active-sessions API adds an optional
`service_name` field, omitted when the client does not report one. The value is
display metadata supplied by the client and is not an authenticated identity.
No persisted data changes.

Concurrency conflicts carry `2001`; unclassified backend errors carry `2012`.
Preserve unknown codes and original exceptions. Never classify message wording
or automatically retry a failed append/commit. Applications own command retries.
The release checklist must record exact broker and SDK versions and requalify
Portia's stale-append and pending-batch assertions before release.

## Rust embedding API: write policies and delivery errors

`KvMessage::Commit::persistence` takes `fitz::domains::CommitPersistence` so the
domain message does not expose the storage engine's option type. Construct the
Fitz policy directly:

```rust,ignore
persistence: fitz::domains::CommitPersistence::Buffered,
```

Broker configuration carries Fitz `WritePolicy` values into crate-private
domain construction. Each durable store performs the one-way conversion to
Midge options immediately before its commit boundary. Domain endpoints, actors,
stores, and constructors are no longer Rust embedding APIs. KV wire flags and
persisted data formats do not change; network SDK consumers need no migration
for this refactor.

`SendError` is intentionally source-breaking for exhaustive Rust matches. It now
preserves `Timeout`, `InvalidPayload { len, max }`, and `UnsupportedPayload`
instead of folding those outcomes into `ActorStopped` or `SinkPanicked`. Add
explicit match arms for the new variants. `ActorRef::send_detailed` and the
corresponding `Context::*_detailed` methods continue to expose the complete
`RouteError::DeliveryFailed(destination, cause)` value.

The boot-owned all-domain composition type is now named `BrokerDomains` rather
than `DomainHandles`. It is implementation plumbing, not a stable application
integration surface; embedded callers should depend on domain-specific ports or
the `Runtime` facade.

`MailboxSink::deliver_high_priority` remains required. Implementations with one
lane explicitly forward to `deliver`; managed mailboxes explicitly use their
separate control lane. No priority behavior changes implicitly.

## Upgrade Strategy

1. Read [development/format-compatibility.md](../development/format-compatibility.md).
2. Review [development/release-policy.md](../development/release-policy.md).
3. Test the upgrade path with representative data and a recoverable copy.
4. Plan a bounded maintenance replacement for each Fitz node. Fitz does not coordinate rolling state transfer between nodes.

## Route Family Identity Map Migration

The hardened broker resolves route family server-side from verified identity
context. Configure `FITZ_ROUTE_FAMILIES=1,2,...` with the contiguous,
provisioned families that the node may serve, then configure
`FITZ_ROUTE_FAMILY_MAP=identity=family,...` for the identity values accepted by
the node. The default identity claim is `tid`; set
`FITZ_ROUTE_FAMILY_CLAIM=org_id` for Auth0 Organizations.

For Auth0, configure Fitz with the Auth0 API audience, the Auth0 JWKS URL, and a
route-family map keyed by Auth0 organization IDs. See
[../user-guides/auth0.md](../user-guides/auth0.md).

Update token issuers to emit identity context and one supported permission
source, and stop emitting all removed legacy Fitz auth shapes:
`fitz.route_family`, `fitz.permissions`, JWT `realm`, JWT `areas`, and JWT
`scopes`. A hardened node rejects authenticated `CONNECT` when the configured
identity claim is missing, unmapped, or maps to an unprovisioned family.
Anonymous mode always uses route family `1`.

## Breaking Admin Route Migration

Admin domain routes now require a concrete family path segment. Replace every
`/api/v1/{domain}/...` request with `/api/v1/{family}/{domain}/...`; do not use
`family` or `route_family` query parameters as a fallback. The removed
domain-first paths return `404`. Route-family values are `u32` identifiers:
wire and admin values above `u32::MAX` are rejected rather than clamped.

### Routed Queue reserve and Stream read upgrade

Existing concrete Queue RESERVE clients remain wire compatible: each item is
still `[message_id][lease_token][body]`. Clients that send the new wildcard
RESERVE form must decode each returned item as
`[concrete_route][message_id][lease_token][body]` and use that route for EXTEND
or COMPLETE. Stream READ now prefixes every event, filtered marker, and filtered
range with `concrete_route`; mixed broker/client versions cannot decode Stream
responses. The byte-exact response layouts are defined in
[the Queue wire contract](../clients/spec/queue-rpc.md) and
[the Stream wire contract](../clients/spec/stream.md).

Existing Stream stores require an offline event export/replay into a fresh
store, or an intentional clear and rebuild of persisted Stream state. The
promotion-frontier generation marker changes to D4 (`[0, 0xD4, 2]`); startup
rejects the D3 marker with reset-required guidance before decoding or scanning
any D3 pages. Compact area/realm pages now require persisted route identity and the old
route-less markers are rejected. Take and retain a pre-upgrade snapshot. To roll
back, restore that snapshot and the prior broker/client versions together.

### Schedule delivery-mode client upgrade

Upgrade every client Schedule codec atomically with the broker. CREATE entries
are now `[route][cron][mode][payload]`; CREATE_BATCH repeats that shape; LIST
entries return `[route][cron][mode][payload]`. Use `0` for broadcast and `1` for
single delivery. Unknown values fail with `ERR_INVALID_DELIVERY_MODE` (`7008`).
SCHEDULE_NOTIFY (`705`) is a clean wire break from
`[subscription_id][payload]` to `[subscription_id][exact_route][payload]`.
Upgrade every Schedule client decoder before routing traffic to the new broker.
Rollback requires restoring the prior broker and prior client codec together;
mixed versions cannot safely decode 705 frames.

Schedule backend unavailability and saturation now use the dedicated
`ERR_BACKEND_ERROR` (`7010`) wire code. Upgrade clients to preserve and classify
that code as transient, subject to operation replay safety. Do not map these
failures to `ERR_PARSE_ERROR` (`7004`), which incorrectly tells callers that
their cron or payload is malformed.

### Subscription registration contract

KV, Queue, Notice, Stream, RPC, Schedule, and Lease now share strict
whole-segment `*`/`**` registration validation, a 1,024-total-registration
session limit, and a separate 128-wildcard-registration limit. Duplicates
remain idempotent and do not consume an additional slot. Clients must recognize
the domain-specific validation and limit responses: KV
1012/1013, Stream 2010/2011, Notice 3002/3003, Queue 4010/4011, and RPC
6012/6013 use their existing codes. Schedule SUBSCRIBE/UNSUBSCRIBE errors are
uncoded, while LIST uses 7006/7007. Lease uses its existing uncoded
subscription-error response.

Lease `SUBSCRIBE` and `UNSUBSCRIBE` now accept the shared generic
three-segment selector grammar, including whole-segment `*` and valid
non-adjacent `**` forms. Existing exact subscriptions remain wire compatible;
new wildcard callers must use an updated SDK that applies the same grammar as
the broker and handles both the 1,024-total and 128-wildcard registration
limits. `LIST`
(message 410) is a clean protocol addition with typed 5011/5012
cursor/selector failures, and each supported SDK now provides a high-level
subscribe-before-list inventory observer. Upgrade broker and observer clients
together before enabling patterned fleet observation. ACQUIRE now rejects an
`owner_id` longer than 512 bytes so every legal holder can fit in a LIST item.

Queue availability notifications now carry the concrete three-segment Queue
resource route rather than a synthetic `/ready` suffix. Update Queue
notification routing before upgrading the broker.

### Schedule cron day-field compatibility

Schedule evaluation now follows standard cron semantics when both day-of-month
and day-of-week are restricted: a date fires when either field matches.
Previously, Fitz required both fields to match. Review existing schedules that
restrict both fields before upgrading because they can fire more often after
the change. The broker also rejects calendar-impossible expressions during
CREATE and startup recovery instead of fabricating a later fire time.

Update admin grants to either `*` or canonical decimal family IDs. Symbolic,
non-canonical, and overflowed grants are rejected when a session is created or
validated.

## Stream `**` Selector Aliases Now Reach Authorization

The two canonical `**` aliases in routing-design.md §8.1, `stream://**` and
`stream://{realm}/**`, were rejected during ingress authorization because Stream
routes were canonicalized through the generic realm/area/resource parser, which
requires three segments. Clients running with authorization enabled could not
use either alias; with authorization disabled they worked, because the rejection
happened only on the authorization path.

Stream selectors now canonicalize through the §8.1 grammar and fold to their
expanded spelling, so `stream://acme/**` authorizes identically to
`stream://acme/*/*` as §11.2 requires. Two consequences for operators:

- Permissions written either way now grant the same concrete-route language. No
  permission rewrite is required, but a grant that was previously unreachable
  will now take effect. Review Stream grants containing `**` before upgrading.
- Noncanonical spellings such as `stream://acme/**/orders`, `stream://*/**`, and
  `stream://**/orders` are now rejected at ingress instead of passing the
  generic depth check and failing later in the domain. Requests using them
  change from a domain-level error to an authorization-level rejection.

Concrete Stream routes are unaffected: `BEGIN` still addresses
`{realm}/{area}/{resource}/{operation}` and still authorizes against its
resource identity.

## Removed Runtime Matcher And Routing Helpers

The following previously `#[deprecated]` `fitz::runtime` items have been
removed:

| Removed | Replacement |
| --- | --- |
| `runtime::matcher::extract_route_segments` | `runtime::matcher::extract_route_segments_borrowed` |
| `runtime::matcher::match_pattern_segments` | `Pattern::matches` / `Pattern::matches_str` |
| `runtime::matcher::match_pattern_segments_borrowed` | `Pattern::matches` / `Pattern::matches_str` |
| `runtime::routing::RouteFamily::from_u32` | `RouteFamily::new` (identical behavior) |
| `runtime::router::Router::resolve_domain_sink` | `Router::route_to_domain` |

The `match_pattern_segments` helpers compared path segments only and did not
enforce a pattern's scheme; `Pattern::matches` does. Callers that relied on the
segment-only comparison must add their own scheme check, or they will accept
routes from other domains.

`Router::route_to_domain` resolves the sink and delivers in one step, so the
route-miss path stays instrumented; resolving the sink separately bypassed the
mismatch counter.

`runtime::Scheduler::new` no longer takes a worker-thread count. Each spawned
actor already gets its own processing thread, so the argument had no effect;
call `Scheduler::new()`.

## Removed KV Authorization And Metrics Facades

The public `fitz::domains::kv::SessionActor` authorization helper has been
removed. Send KV frames through runtime ingress, which authorizes BEGIN against
the exact `kv://{realm}/{area}/{resource}` route and keeps subsequent
transaction operations session-owned. Direct state-machine tests may continue
to use `fitz::domains::kv::KvActor`, but application authorization must not be
reimplemented around it.

The public `fitz::domains::kv::KvMetrics` path has also been removed. Configure
KV metrics through `KvDomain::with_metrics` before registering the sink with
the router. The consuming configuration method rebuilds the sink's private
actor and returns the configured sink.

## Breaking: Single-Generation Storage Formats

**This upgrade cannot read any store written by an earlier broker.** Every
prior-generation storage reader has been removed across Queue, Schedule, and
Stream. Old rows are not migrated, and in the Schedule case they are not even
detected — they are silently ignored.

Queue enqueues now write the versioned split header plus a separate body row.
Previously the enqueue path wrote the older embedded-header encoding and rows
were only rewritten into the split layout when a message was redelivered or
dead-lettered.

See [../development/format-compatibility.md](../development/format-compatibility.md)
for the per-domain format detail.

**Required procedure:** drain every queue, stream, and schedule before
upgrading, then start the new broker on a fresh storage path. There is no
in-place upgrade and no rewrite tool. Rollback means restoring the pre-upgrade
store snapshot together with the old broker binary.

`FITZ_STREAM_STORAGE_LAYOUT` no longer accepts the `legacy`, `legacy-covering`,
or `covering` aliases; `promotion-frontier` is the only layout.

## New Domain Delivery-Drop Metrics

RPC previously discarded undeliverable client responses, including terminal
error responses, with no log or counter. Dashboards can now alert on:

- `fitz_rpc_response_drops_total` (new)
- `fitz_kv_notify_drops_total` (now exposed through `DomainStats`)

Existing drop-counter names are unchanged, including
`fitz_notice_delivery_drops_total`, which keeps its `delivery` spelling rather
than the `notify` spelling used by the other domains.

## Stream Rust API Cleanup

Construction code must call `StreamDomain::try_new` and handle
`StreamSinkInitError`. The historical panic-on-initialization
`StreamDomain::new` compatibility wrapper was removed.

The client-facing `StreamWriteMode` now contains only `Buffered` and `Sync`.
Cloud provider acknowledgement remains a broker storage-policy choice for
`Sync`; callers must replace `StreamWriteMode::CloudStrict` with `Sync` and
configure cloud-strict write options when constructing the sink.

The unused `StreamEvent`, `parse_stream_route`, and public `StreamMetrics`
paths were removed. Use protocol `StreamMessage` values, the typed
three-segment Stream selector grammar, and `StreamDomain::with_metrics`,
respectively.

## Pre-Upgrade Checklist

1. Back up durability-sensitive state.
2. Validate rollback image is available.
3. Confirm client compatibility for target version.
4. Freeze nonessential schema or config changes.
5. Confirm the broker has `FITZ_ROUTE_FAMILY_MAP` entries for every identity value expected in incoming tokens.
6. Drain every queue, stream, and schedule, then provision a fresh storage path — persisted state from an earlier broker is unreadable.

## During Upgrade

1. Stop traffic to the single broker node and allow graceful shutdown to drain active sessions.
2. Replace the node and wait for readiness validation before restoring traffic.
3. Monitor auth errors, route mismatches, and tail latency.
4. Stop rollout on sustained error growth.

## Post-Upgrade

1. Execute smoke tests for each domain.
2. Verify metrics continuity.
3. Record upgrade notes and any required mitigations.

## Queue persistence is always best effort

Remove `FITZ_QUEUE_WRITE_POLICY=buffered` or `strict` before upgrading; those
settings now fail startup. The legacy value `fast` is accepted, and leaving the
setting unset selects the same unconditional best-effort behavior. Queue skips
WAL in both local and cloud storage and persists in the background.

An enqueue or ACK response does not guarantee crash recovery. Unpersisted
mutations and ID reservations can be lost, lost ACKs can cause redelivery, and
unpersisted IDs can be reused after a crash. Producers must regenerate missing
work and consumers must tolerate duplicates. `FITZ_QUEUE_LOSS_WINDOW_MS` sets a
target flush interval, not a durability deadline. Strict cloud durability for
other domains does not change Queue acceptance.

## Breaking change: explicit KV and Stream COMMIT persistence

KV BEGIN now contains `[u32 route_len][route][u8 mode]` only. Remove its old
persistence byte. KV COMMIT now requires
`[u64 tx_id][u32 route_len][route][u8 persistence]`. Stream COMMIT keeps
`[u64 session_id][u8 persistence]`. In both domains, `0` is Buffered and `1` is
Sync; missing, invalid, or trailing fields are rejected. Update broker and SDKs
together; old KV frames are unsupported.

BEGIN creates scope and transaction/isolation state without choosing persistence.
Call COMMIT with an explicit Buffered or Sync choice for each transaction. Do not
silently commit a context-managed transaction on scope exit; explicitly commit
inside the scope, or roll back unfinished work. Local choices map to Buffered/Sync;
cloud choices map to CloudAsync/CloudStrict. `FITZ_STORAGE_CLOUD_DURABILITY`
continues to select Schedule's server-owned policy and cannot downgrade a KV or
Stream Sync commit. Queue persistence remains always best effort.

Server implementation: [Fitz #471](https://github.com/cntryl/fitz/issues/471).
Coordinated SDK updates: [.NET #54](https://github.com/cntryl/fitz-dotnet/issues/54),
[TypeScript #52](https://github.com/cntryl/fitz-ts/issues/52),
[Go #29](https://github.com/cntryl/fitz-go/issues/29),
[Rust #31](https://github.com/cntryl/fitz-rs/issues/31),
[Python #17](https://github.com/cntryl/fitz-py/issues/17).
