# Migration Guide

This guide covers safe upgrades between Fitz releases. Upgrades to 0.4.0 and
earlier are in the [guide for older releases](migration-guide-older.md).
Before deploying a version with the renamed broker environment keys, update
your deployment using the [configuration migration table](../user-guides/vars.md#migrating-renamed-settings).

## Midge 0.12.1 needs new storage (breaking)

The release after Fitz 0.6.1 uses a Midge version after 0.12.1, which opens only
database FORMAT 12. It refuses a database, cache or backup of an earlier version with
`Compatibility error` and does not change it. There is no migration and no
rollback of a FORMAT 12 database to an older broker.

- **Local storage:** set `FITZ_STORAGE_PATH` to a new, empty directory.
- **Cloud storage:** use a new, empty prefix and a new, empty cache. An
  S3-compatible bucket or an Azure account must have object versioning enabled
  before the first start.
- **Planned cloud handoff:** give each replacement a new, empty cache.
- **Rollback:** keep the old storage and run the old broker on it. Data written
  since the switch stays in the new storage.
- **Buffered cloud commits** now wait for the sync of the local log, so the
  speed of the cache disk affects them.
- **Buffered local commits** no longer wait while the log is synced. A crash
  before that sync completes can also lose up to 4 MiB of the writes that came
  after it started, plus the transaction that crosses the limit. Sync commits
  are not affected.
- **Backups during a cloud handoff** can fail with `Fenced`, because the new
  broker deletes log and table files that it no longer needs. Run the backup
  again from the new broker.

See the [Midge migration guide](https://github.com/cntryl/midge/blob/v0.12.1/docs/operations/migration-guide.md#0120-hard-break).

## Queue and Schedule writes are always buffered

Queue and Schedule now answer a request once its change is in the local log.
Storage syncs the log, and uploads it in cloud mode, in the background.

- **Queue** used to skip the log and write its data in the background every
  100 ms. A crash now normally loses less, but each write costs more: in a test
  on Linux, the requests of a single client took about twice as long.
- **Schedule** used to wait for the sync of the log, and in cloud mode for the
  provider with `FITZ_STORAGE_CLOUD_DURABILITY=strict`. A crash can now lose a
  CREATE or CANCEL accepted just before it, and can repeat or skip an occurrence
  that was due just before it.
- **Removed settings:** `FITZ_STORAGE_CLOUD_DURABILITY`, `FITZ_QUEUE_WRITE_POLICY`,
  and `FITZ_QUEUE_LOSS_WINDOW_MS`. The broker ignores them, except that the value
  `strict` stops the start, because it asks for more than the broker now does.
- **Removed metric:** `fitz_queue_fast_flush_failures_total`. Remove alerts on it.
- **No startup repair of Queue data:** the broker no longer removes messages
  that an older one stored without their header or body after a crash. Empty the
  queues before the upgrade if an older broker crashed.
- **Embedding API:** `WritePolicy::BestEffort`, `CloudDurabilityMode`, and the
  `BootConfig` fields and methods for the removed settings are gone.
  `BootConfig::broker_write_policy` returns the policy of both domains.

KV and Stream are not affected.

## Upgrading from 0.5.4 to 0.6.0

For **0.5.4 to 0.6.0**, review the changes below through
[Admin search](#admin-search-matches-route-prefixes). Before switching binaries,
stop writers, shut the broker down cleanly and keep a verified backup. If the
new broker crashes, recover with 0.6.0 and shut it down cleanly before rolling
back. Check the [cloud database exception](#midge-0113-to-0114) for stores
previously opened in salvage mode.

For Stream exports, keep a pre-upgrade copy if you may need to restore it with
0.5.4. That version rejects [artifacts with discriminators](../development/domain-snapshots.md)
even though it can read the existing Stream database.

Fitz 0.6.0 uses Midge 0.11.10. Lease records, backup manifests and admin
responses keep their UTC timestamp format. The updated LZ4 compressor can
produce different bytes for the same Stream page. Both broker versions read
the compressed pages using the existing storage format.

## Waiting frames can use more memory

Check the memory limit of small brokers before upgrading. Frames that wait in TCP
and WebSocket sessions could hold 64 MiB in the whole broker. One stalled route
family or a few busy clients could use all of it, and then the broker closed
sessions that had done nothing wrong and refused new ones. The limits are now:

| Frames held by | Before | Now |
| --- | --- | --- |
| A session | 8 MiB, both directions together | 8 MiB for each direction |
| A route family | 64 MiB, shared by all families | 72 MiB |
| The broker | 64 MiB | 144 MiB, up to 216 MiB with replies and RPC messages, plus 72 MiB for forwarded RPC responses |

- **Plan 242 MiB more for the worst case.** With 1,000 connections, waiting frames
  can use 306 MiB, up from 64 MiB. For one authenticated family alone the bound
  is about 162 MiB, including the 36 MiB share of the forwarding allowance, two extra
  messages and the session floors. Concurrent admissions can briefly raise the
  ordinary family share. A broker whose clients read their replies
  and whose domains keep up uses much less.
- **More clients can stop reading at the same time** before the broker refuses
  work. As before, each of them also costs a copy of what is being written to it:
  up to one message and 64 KiB. If your replies are large, allow for that on top of
  the 242 MiB.
- **If a broker has little memory**, raise the limit of its container by 242 MiB.
  Storage takes half of that limit by default, so set
  `FITZ_STORAGE_MEMORY_BUDGET_BYTES` to its present value at the same time. If the
  container cannot get more, lower that setting by 242 MiB instead. In cloud mode
  storage needs at least 256 MiB, so this works only from a limit of 996 MiB. A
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
  family closed, until they read again or their connections end. One such family no
  longer causes this in another one, unless that holds 54 MiB or more itself.
- **`fitz_transport_dropped_messages_total{domain="notice"}` is new.** It counts
  the publishes without an acknowledgement that did not fit. No metric counted
  them before.

## Clients that stop reading are disconnected after a minute

The broker used to keep the connection of a client that no longer read, with its
unread messages, subscriptions and worker registrations, for as long as its machine
answered. Now it closes a TCP or WebSocket connection when messages wait for the
client and it has taken no byte of them for 60 seconds.

- **Check clients that stop reading on purpose**, for example consumers that hold
  back a stream by not reading from the socket for minutes. They have to keep
  reading, or reconnect. Clients that read slowly, or that have nothing to read, are
  not affected.
- **Slow WebSocket clients stay connected longer.** The broker closed them when they
  had not answered a ping within 10 seconds, even if the ping still waited behind
  other messages. Now it does not expect an answer while the client still takes
  messages that wait on the machine of the broker. A client that leaves messages in
  its own receive buffer for longer than 10 seconds is still closed.
- `fitz_write_timeouts_tcp_total` and `fitz_write_timeouts_websocket_total` are new
  and count the closed connections. See
  [clients that take nothing](resource-limits.md#clients-that-take-nothing).

## RPC workers with a full queue stay connected

The broker used to close a worker's connection when a call did not fit into its
outbound queue. The refused caller got `6005`, and every running call of that worker
ended with `6050`. Large calls with a high `max_concurrent` were enough to cause this
while the worker read normally.

- The worker now stays connected and keeps its running calls. The call goes to
  another worker with room, or waits.
- Callers therefore see fewer `6005` and `6050`. When all workers are slow, a call can
  end with `6007` at its deadline instead of with an immediate `6005`.
- Waiting calls count as pending. Each route family can hold 64 MiB of waiting
  bodies, routes and trace contexts. A call that would exceed this limit or the
  call count gets `6005`. See [resource limits](resource-limits.md#transport-byte-admission).
- A worker connection holds at most 4 MiB of calls that it has not read, or one
  message if that limit is larger.
- `fitz_rpc_worker_queue_full_total` counts how often a worker had no room for a call.
- A worker's response reserves space for the forwarded reply before admission.
  The broker can hold both copies at once. The additional allowance is shared
  across families and the worker waits for it for up to five seconds.
- A worker that takes nothing at all is disconnected after a minute, as described
  above.

## KV and Stream clients can check the write count at COMMIT

Clients that pipeline writes can now negotiate Wire 3 capability 6 and send
the intended write count with COMMIT. A mismatch gives KV `1059` or Stream
`2058` before the broker stores any of the batch. Check HELLO on every new
connection. Older brokers skip the field, so wait for every write to succeed
before sending COMMIT when the capability is unavailable. See the
[extension registry](../clients/spec/extension-registry.md#commit_write_count).

## Queue messages and Stream events keep their trace context

This affects only clients that negotiate capability 5 (`trace_context`). Until
now the broker dropped the value that came with an ENQUEUE or a Stream APPEND.

- **The broker stores it** in a row of its own, with up to 1,024 bytes for each
  message or event. Producers that already send trace contexts use more storage
  after the upgrade. To avoid that, do not send the field with ENQUEUE and
  APPEND. Messages and events without one are stored exactly as before.
- **RESERVE and READ answers and Stream NOTIFY can have an extension field** for
  sessions that negotiated the capability. A client must skip extension fields
  that it does not know, as Wire 3 requires. Other sessions get the same bytes as
  before.
- **Existing data needs no migration.** Messages and events from before the
  upgrade have no trace context.
- **Going back to 0.5.4 is possible** without a conversion, also after trace
  contexts were stored. 0.5.4 ignores the additional rows and returns the
  messages and events without them. When 0.5.4 deletes a message, or drops a
  stream resource or area, these rows stay behind and take space until their TTL
  ends, if they have one. Leftover Stream rows also go when that resource, area
  or realm is dropped again. They are never returned for another message or
  event.

See the [extension registry](../clients/spec/extension-registry.md#stored-trace-contexts)
for the field and its limits.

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
- **`unavailable_fields` of family stats and topology also lists cut counts.** A
  count that is taken from a bounded page of rows is listed when the family has
  more rows than the page holds, in every domain. The value is then too low.
- **The broker topology and the MCP stats of the whole broker use the published
  counts.** Queue, KV, RPC, Lease, Schedule and Stream counts include queues and
  other resources beyond the listed page, so a backlog there now marks its lane.
  `unavailable_fields` lists what only the page tells, such as Stream counts and
  Notice subscriptions, and what a failed family leaves unknown.
- **One slow request no longer marks Schedules.** Schedule and Stream count slow
  requests (over 100 ms) as latency pressure when there are three of them, or a
  quarter of at least five requests. The entry says that the latency is that of
  the whole domain.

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
holds all the bytes or messages that it may, raises neither.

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

## Midge 0.11.9 to 0.11.10

The timestamp library changed for lease checks, backups and cloud request
signing. Stop the broker cleanly before switching versions. If a writer
crashes, finish recovery with the version that wrote the database and shut
it down before rolling back. See the
[Midge migration guide](https://github.com/cntryl/midge/blob/v0.11.10/docs/operations/migration-guide.md#0119-to-01110).

## Midge 0.11.8 to 0.11.9

Both releases use the same database format. Midge 0.11.9 drains recovered
and retried cloud log uploads before sealing the log at shutdown. If a
writer loses its lease after publishing an entry, it stops taking writes
and fails outstanding durability waits. Let the current lease holder
recover the published entry before resuming traffic.

After a crash, finish recovery with 0.11.9 and stop it cleanly before
rolling back. If recovery fails, restore a verified backup. See the
[Midge migration guide](https://github.com/cntryl/midge/blob/v0.11.9/docs/operations/migration-guide.md#0118-to-0119).

## Midge 0.11.7 to 0.11.8

Stop the broker cleanly before upgrading or rolling back. Both versions use
the same database format and durability rules. Midge 0.11.8 reads one full
file index at a time during scans and compaction. If the first Schedule scan
runs out of storage memory, Fitz retries in small pages on the same snapshot.
Later Fitz versions do not retry, because current Midge versions no longer need it.
Keep the existing budget. See the
[cloud storage measurements](performance-tuning.md#memory-for-cloud-storage)
and the [Midge changelog](https://github.com/cntryl/midge/blob/v0.11.8/CHANGELOG.md#0118---2026-12-25).

## Midge 0.11.6 to 0.11.7

Stop the broker cleanly before upgrading or rolling back. Both versions use
the same database format and durability rules. Midge 0.11.7 reserves
separate space for publishing cloud flush metadata so that writes can resume
while the data waiting to be flushed still occupies memory.

Keep the existing storage budget. A restart may need more memory to read
the file indexes for long Schedule routes. See the
[cloud storage measurements](performance-tuning.md#memory-for-cloud-storage)
and the [Midge changelog](https://github.com/cntryl/midge/blob/v0.11.7/CHANGELOG.md#0117---2026-12-25).

## Midge 0.11.5 to 0.11.6

Stop the broker cleanly before upgrading. Midge 0.11.6 keeps the same
database format and durability rules as 0.11.5. You can roll back after a
clean stop. For a cloud flush that has already committed locally, Midge now
retries only the metadata upload. This avoids growing the publication record
on each retry. A small memory budget can still stall writes and delay startup.
See the [cloud storage measurements](performance-tuning.md#memory-for-cloud-storage)
and the [Midge changelog](https://github.com/cntryl/midge/blob/v0.11.6/CHANGELOG.md#0116---2026-12-25).

## Midge 0.11.3 to 0.11.4

Stop the old broker cleanly and start the updated broker with the same storage
configuration. Existing stores need no data conversion. Check these points first.
The [Midge 0.11.4 changelog](https://github.com/cntryl/midge/blob/v0.11.4/CHANGELOG.md#0114---2026-12-23)
has the details.

- **Cloud databases that were salvaged before: back up before the first start.**
  Fitz itself never salvages a database, so this concerns only those that were
  opened with Midge's salvage mode by other means. The first start can add a field
  to the write-ahead log catalog that Midge 0.11.3 refuses to read. To roll back,
  restore that backup. Every other database can go back to 0.11.3 as it is, after a
  clean stop.
- **`GCS_HMAC_SECRET` must be the secret exactly as Google shows it.** Midge used
  to decode it from base64 first. If you encoded the secret to make that work,
  configure the original now. Otherwise every request to the bucket is refused.
- **After a crash, a broker on local storage can take about 45 seconds longer to
  start.** It waits until the lease of the crashed process has expired, as in cloud
  mode: 1.5 times `FITZ_STORAGE_LEASE_TTL_SECS` after its last renewal. A container
  that restarted with the same process ID and host name used to take over at once,
  but so did a second container that ran at the same time. `/livez` answers 200
  meanwhile, and `/startupz` and `/readyz` answer 503. Allow twice the lease TTL for
  startup, and at least 60 seconds. A clean stop still releases the lease at once.
- **With `FITZ_STORAGE_WRITER_GENERATION`, that broker exits instead of waiting**
  and names `a newer deployment generation`. Your supervisor has to start it
  again until the lease has expired. This is not new.
- **A local database without its `wal` directory, or without the ledger in it, is
  refused.** The broker used to start without the rows that were only in that log.
  Put the directory back, or
  restore a backup.
- **Local storage accepts transactions of more than 64 MiB.** With enough memory,
  a KV COMMIT of that size used to answer `1006`.
- **Storage spans changed.** Numbers such as `midge.batch.bytes` are now exported
  as numbers and not as text, and `midge.cloud.bytes` counts all uploads. Adjust
  trace filters and dashboards that use them.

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
cloud choices map to CloudAsync/CloudStrict.

Server implementation: [Fitz #471](https://github.com/cntryl/fitz/issues/471).
Coordinated SDK updates: [.NET #54](https://github.com/cntryl/fitz-dotnet/issues/54),
[TypeScript #52](https://github.com/cntryl/fitz-ts/issues/52),
[Go #29](https://github.com/cntryl/fitz-go/issues/29),
[Rust #31](https://github.com/cntryl/fitz-rs/issues/31),
[Python #17](https://github.com/cntryl/fitz-py/issues/17).
