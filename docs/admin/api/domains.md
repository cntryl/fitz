## Domain-Specific Endpoints

Admin domain routes are mounted under `/api/v1/{route_family}/{domain}/...`.
Every domain read or mutation must name a concrete provisioned route family;
the former domain-first `/api/v1/{domain}/...` paths are removed and return
404. Wildcard admin sessions may use `/api/v1/all/{domain}/...` only for
aggregate reads. Paths under `/admin/{domain}/...` or
`/api/v1/admin/{domain}/...` are not mounted.

In the endpoint examples below, insert `/{route_family}` between `/api/v1` and
the domain name. Query parameters formerly used only to select a route family
are no longer accepted as a substitute for that path segment.

### KV Domain
All KV admin responses separate durable committed data from live transaction
coordination. Committed values persist according to storage commit semantics,
but open transactions shown here are current-process in-memory state only. They
disappear on disconnect cleanup or broker restart and do not imply durable
transaction recovery.

For committed-row browsing, `cursor` is the base64 `next_cursor` from a prior
page with the same `starts_with` prefix. Each page starts strictly after the
cursor key. When more matching rows remain, `has_more` is true and
`next_cursor` identifies the last key returned. Invalid encoding or a cursor
outside that prefix is a client request error (`400`). An unavailable KV backend is
reported as `503`. Neither result changes committed data.

#### Get KV Resource
```
GET /api/v1/kv/realms/{realm}/areas/{area}/resources/{resource}
```
`transactions_active` counts only live session-scoped transactions for the
current broker process, read-only ones included. It resets on disconnect cleanup
or broker restart. `diagnostics` counts read-write transactions only, because a
read-only transaction blocks nobody.

**Response**:
```json
{
  "realm": "prod",
  "area": "app",
  "resource": "users",
  "transactions_active": 1
}
```
#### List KV Transactions For A Resource
```
GET /api/v1/kv/realms/{realm}/areas/{area}/resources/{resource}/transactions
```
`tx_id` is a session-scoped runtime handle for the currently running broker
process. It is not a durable recovery token, and the listed transactions do not
survive disconnect or restart.

**Response**:
```json
{
  "transactions": [
    {
      "tx_id": 1234567890,
      "realm": "prod",
      "area": "app",
      "resource": "users",
      "mode": "session:42:readwrite",
      "started_at": "2026-01-31T10:30:00Z",
      "operations_count": 5,
      "idle_seconds": 12
    }
  ]
}
```

Read-only and read-write transactions are listed. `mode` names the session that
owns the transaction and ends in `readonly` or `readwrite`. A `tx_id` is only
unique within its session. `operations_count` counts the accepted reads and
writes, and `idle_seconds` is the time since the broker's last answer for the
transaction. The broker ends idle transactions after
[`FITZ_KV_IDLE_TRANSACTION_TTL_SECS`](../../user-guides/vars.md), and search
labels a transaction `stale` once it has been idle for more than 300 seconds.
With a lower limit, no transaction gets that old.

When the stored KV resources cannot be read, the KV realm, area, resource and
comparison endpoints answer 503 instead of an empty result.
### Stream Domain
Stream admin responses combine durable committed stream metadata with live
current-process append-session counts. Committed streams remain visible after
restart because `offset`, `watermark`, and `size_bytes` come from durable
metadata. `sessions_active` counts only live append sessions on the current
broker process and resets on disconnect cleanup or broker restart. Consumer
cursors remain client-managed; there are no durable broker-side cursor groups.

#### Browse Stream Inventory

`GET /api/v1/{family}/stream/inventory` returns a bounded page of committed
inventory for one concrete route family. Omit both scope parameters to browse
realms, add `realm` to browse its areas, and add `area` to browse that area's
resources. Resources include committed event counts and stored sizes. Pass
`next_after` as `after` in the same scope to continue. The default page limit
is 50 and the maximum is 100. A realm page may have an empty `entries` array
and a continuation when a page window contains realms from other domains.

The admin browser requests one page for the current scope. The resource list
uses a storage prefix seek outside the Stream actor and requests live counters
only for the returned resources. Midge caches the block where an inventory
scan starts in each sorted table and skips caching subsequent blocks, so a
long scan leaves more room for point reads.
An exact resource detail uses one metadata lookup plus live counters for that
resource. Event payloads are loaded separately on request.

#### List Stream Resources In An Area
```
GET /api/v1/stream/realms/{realm}/areas/{area}/resources
```
**Response**:
```json
{
  "realm": "prod",
  "area": "events",
  "resources": [
    { "resource": "orders", "committed_event_count": 384922, "size_bytes": 52847392, "sessions_active": 3 },
    { "resource": "payments", "committed_event_count": 812, "size_bytes": 98304, "sessions_active": 0 }
  ]
}
```
Concrete-family paths report only that family. `/api/v1/all/...` sums committed
event counts, storage bytes, and live append sessions for identical resource
paths across accessible families.

#### Get Stream Resource Detail
```
GET /api/v1/stream/realms/{realm}/areas/{area}/resources/{resource}
```
**Response**:
```json
{
  "realm": "prod",
  "area": "events",
  "resource": "orders",
  "offset": 384921,
  "watermark": 384921,
  "size_bytes": 52847392,
  "sessions_active": 3
}
```
#### Notes
- `offset` is the last committed resource offset.
- `watermark` is the highest committed visible offset for that resource.
- `size_bytes` is derived from durable committed-byte metadata.
- `sessions_active` is a live append-session count only; it is not a durable writer inventory.
- Stream subscriptions remain session-scoped best-effort delivery and are not represented as durable admin state.
### Notice Domain
All Notice admin responses reflect live in-memory broker state only. Notice subscriptions are session-scoped, disappear on disconnect, and are not restored after broker restart.

A Notice family that fails closed serves nobody until the broker restarts, and its subscriptions leave all views. For that family, the resource list, the resource detail and the subscription, delivery and event views answer `503` with a message that names the failed family. The MCP tools `inspect_resource_detail` and `inspect_resource_timeline` refuse that family with the same message. The views under `/all/` keep showing the healthy families. Of these, the resource detail and the events have `diagnostics`, which then report `worker_starvation` with severity `critical` and name each failed family. The `/all/` resource and subscription lists only leave out the rows of a failed family and do not say so.

The Notice resource list includes `subscriptions_active`,
`notifications_received`, and `publishes_per_minute`. These are current-process
counters and rates, not durable delivery history. `/all/` sums identical paths
across accessible families.

#### Get Notice Resource Detail
```
GET /api/v1/notice/realms/{realm}/areas/{area}/resources/{resource}
```
`subscriptions_active` counts only current in-memory subscriptions matching this
resource. It resets on disconnect cleanup and broker restart.

**Response**:
```json
{
  "realm": "prod",
  "area": "events",
  "resource": "orders",
  "subscriptions_active": 3
}
```

#### List Active Resource Subscriptions
```
GET /api/v1/notice/realms/{realm}/areas/{area}/resources/{resource}/subscriptions
```
`created_at` is the time the current in-memory subscription was created.
`notifications_received` counts the notifications that the current in-memory
subscription's session accepted, and resets when the client reconnects or the broker restarts.

**Response**:
```json
{
  "subscriptions": [
    {
      "subscription_id": 42,
      "session_id": "sess_abc123",
      "realm": "prod",
      "pattern": "notice://prod/events/**",
      "created_at": "2026-01-31T10:30:00Z",
      "notifications_received": 1847
    }
  ]
}
```

#### Search Notice Delivery Observations
```
GET /api/v1/{route_family}/notice/deliveries?realm={realm}&area={area}&resource={resource}&q={query}&limit={limit}
```
This route requires a concrete route family, either as the path segment above or
as `route_family` when using `/api/v1/notice/deliveries`. It returns current
broker observations for active subscriptions and live route counters.

#### Notice Statistics
```
GET /api/v1/notice/stats
```
These values are point-in-time in-memory statistics for the running broker instance.
`publishes_per_minute` is estimated from one-second buckets, so its rolling-window
boundary may differ by up to one second; storage remains bounded under high publish rates.

**Response**:
```json
{
  "subscriptions_active": 312,
  "routes_registered": 67,
  "publishes_total": 1847392,
  "publishes_per_second": 95,
  "fanout_ratio": 4.2
}
```
### Queue Domain
Queue admin responses reflect only the current broker's warm in-memory actor state unless otherwise noted. Queue persistence is always best effort, so accepted mutations can be lost on a crash, but warm resource counts and live lease rows can disappear after disconnect cleanup, idle actor eviction, or broker restart until traffic rehydrates that queue. A RESERVE on a name without messages does not do that, so a queue that workers only poll is not listed before its first message.

The broker-wide metrics `fitz_queue_messages_pending`, `fitz_queue_oldest_message_age_seconds`, and `fitz_queue_oldest_backlog_age_seconds` also cover queues that are only stored. The age buckets, and metrics that are filtered to one route family, cover queues in memory only.

#### List Queue Resources Under An Area
```
GET /api/v1/queue/realms/{realm}/areas/{area}/resources
```

#### Get Queue Resource Detail
```
GET /api/v1/queue/realms/{realm}/areas/{area}/resources/{resource}?family={family}
```
`family` is optional on read routes. When omitted, queue detail aggregates warm state across route families that share the same `{realm}/{area}/{resource}` on the current broker. When provided, the response is filtered to that exact queue identity.

`messages_ready`, `messages_delayed`, `messages_inflight`, `messages_dead_lettered`, and `messages_total` are point-in-time counts for the current broker only. They are not a durable catalog of every accepted queue in storage.

**Response**:
```json
{
  "realm": "prod",
  "area": "jobs",
  "resource": "emails",
  "messages_ready": 1847,
  "messages_delayed": 12,
  "messages_inflight": 67,
  "messages_dead_lettered": 4,
  "messages_total": 1930,
  "oldest_message_age_seconds": 0
}
```

#### List Live Queue Inflight Entries For A Resource
```
GET /api/v1/queue/realms/{realm}/areas/{area}/resources/{resource}/inflight?family={family}
```
`family` is optional. When provided, only inflight entries for that exact queue identity are returned.

`inflight_token` and `session_id` describe live in-memory inflight ownership only. They are dropped on disconnect cleanup, invalidated on expiry, and never survive broker restart.

**Response**:
```json
{
  "inflight": [
    {
      "message_id": 123456,
      "family": 1,
      "realm": "prod",
      "area": "jobs",
      "resource": "emails",
      "inflight_token": "987654321",
      "session_id": "12345",
      "expires_at": "2026-01-31T10:35:00Z",
      "attempts": 2
    }
  ]
}
```

#### List Queue Dead Letters For A Resource
```
GET /api/v1/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters?family={family}
```
`family` is optional on reads. Dead-letter rows use Queue's best-effort persistence, and this endpoint only exposes DLQ rows for queue actors that are currently warm on this broker.

**Response**:
```json
{
  "messages": [
    {
      "message_id": 123456,
      "family": 1,
      "realm": "prod",
      "area": "jobs",
      "resource": "emails",
      "dead_lettered_at": "2026-01-31T10:35:00Z",
      "attempts": 3,
      "reason": "max_attempts_exceeded"
    }
  ],
  "truncated": false
}
```
The broker reads the details of dead letters from storage in steps after it loads a queue, and reads one again later if that failed. Until all are read, `truncated` is `true`: the queue counts more dead letters than are listed.

#### Replay Queue Dead Letter
```
POST /api/v1/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters/{message_id}/replay?family={family}
```
`family` is required for destructive queue actions because queue identity includes route family. On success the retained DLQ row is moved back to ready state, its attempts counter resets, and the endpoint returns `204 No Content`.

Replay and purge return `503` when they have no result, and the message says which case it is. If the outcome is unknown, the queue did not answer in time or storage did not confirm the change, so it may still take effect: check the message before you repeat the command, because a second replay can deliver it twice. If the command was not started, or failed before storage took the change, nothing changed.

#### Purge Queue Dead Letter
```
DELETE /api/v1/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters/{message_id}?family={family}
```
`family` is required. On success the retained DLQ row is permanently removed from storage and the endpoint returns `204 No Content`.

### RPC Domain
All RPC admin endpoints expose live in-memory state for the current broker instance only. Worker registrations and pending requests disappear on disconnect or broker restart and are not durable recovery queues.
The broker updates this read model as a coalesced operational snapshot, so very recent subscribe, unsubscribe, timeout, and cleanup events can lag briefly in admin responses. Treat these endpoints as near-live diagnostics, not strongly consistent reads of the hot path.

The RPC resource and operation lists union worker and pending-only routes and report
`workers_registered`, `requests_pending`, and nullable
`slowest_worker_average_latency_ms`. Latency remains null until a worker has
handled a request. `/all/` sums counts and takes the slowest available latency
across accessible families.

The resource operation collection reports distinct matching worker registrations
and complete pending requests for the resource. Each operation row has complete
matching-worker and pending counts. Handled-call and latency fields are based
on currently live exact registrations only; they are null when a matching
wildcard registration prevents attribution to one operation. Do not sum
per-operation worker counts to obtain a distinct resource worker count, because
one wildcard registration can match several operations.

#### List Operations For A Resource
```
GET /api/v1/rpc/realms/{realm}/areas/{area}/resources/{resource}/operations
```
**Response**:
```json
{
  "realm": "prod",
  "area": "compute",
  "resource": "tasks",
  "workers_registered": 2,
  "requests_pending": 1,
  "operations": [
    {
      "operation": "heavy-task",
      "workers_registered": 2,
      "requests_pending": 1,
      "requests_handled_by_live_workers": 1847,
      "slowest_worker_average_latency_ms": 145.0
    }
  ]
}
```

#### Get RPC Operation Detail
```
GET /api/v1/rpc/realms/{realm}/areas/{area}/resources/{resource}/operations/{operation}
```
The counts are point-in-time in-memory values for the running broker process.
`requests_handled_by_live_workers` is present but null when a matching wildcard
registration prevents per-operation attribution. Otherwise it sums currently
live exact-registration counters; disconnect cleanup and broker restart remove
those counters. The call-search endpoint is bounded inspection evidence, not a
source for resource or operation totals.

**Response**:
```json
{
  "realm": "prod",
  "area": "compute",
  "resource": "tasks",
  "operation": "heavy-task",
  "workers_registered": 2,
  "requests_pending": 1,
  "requests_handled_by_live_workers": 1847,
  "slowest_worker_average_latency_ms": 145.0
}
```

#### List Registered Workers For An Operation
```
GET /api/v1/rpc/realms/{realm}/areas/{area}/resources/{resource}/operations/{operation}/workers
```
**Response**:
```json
{
  "workers": [
    {
      "session_id": "sess_abc123",
      "realm": "prod",
      "route": "rpc://prod/compute/tasks/heavy-task",
      "registered_at": "2026-01-31T10:00:00Z",
      "requests_handled": 1847,
      "average_latency_ms": 145
    }
  ]
}
```

#### List Pending Requests
```
GET /api/v1/rpc/pending
```
Pending requests shown here are only those still tracked in memory by the running broker. A restart clears this list immediately.

**Response**:
```json
{
  "requests": [
    {
      "correlation_id": "0123456789abcdef",
      "route": "rpc://prod/compute/tasks/heavy-task",
      "submitted_at": "2026-01-31T10:34:50Z",
      "age_seconds": 10,
      "worker_session_id": "sess_abc123"
    }
  ]
}
```

#### Search RPC Call Observations
```
GET /api/v1/{route_family}/rpc/calls?realm={realm}&area={area}&resource={resource}&operation={operation}&q={query}&limit={limit}
```
This route requires a concrete route family. It combines current pending
requests and worker registrations into a single near-live diagnostic list.

**Response**:
```json
{
  "route_family": 1,
  "limit": 100,
  "observations": [
    {
      "route_family": 1,
      "realm": "prod",
      "area": "compute",
      "resource": "tasks",
      "operation": "heavy-task",
      "route": "rpc://prod/compute/tasks/heavy-task",
      "correlation_id": "0123456789abcdef",
      "state": "pending",
      "age_seconds": 10
    }
  ]
}
```
#### RPC Statistics
```
GET /api/v1/rpc/stats
```
`workers_registered` and `requests_pending` are point-in-time in-memory counts for the running broker process. They reset on restart and should not be interpreted as durable backlog or recovery state.
Like the worker and pending endpoints, these counters are served from the current broker's coalesced admin snapshot and can lag the latest in-flight mutations briefly.

**Response**:
```json
{
  "workers_registered": 34,
  "requests_pending": 12,
  "requests_completed_total": 184739,
  "requests_timed_out_total": 42,
  "operations_per_second": 42,
  "average_latency_ms": 125
}
```
### Lease Domain
All Lease admin responses reflect live in-memory state for the current broker process only. Lease ownership disappears on disconnect cleanup or broker restart, and `fencing_token` values are process-local rather than durable or cross-node identifiers.

The Lease resource list unions owned and waiter-only resources and reports
`active_leases`, `waiters`, and `oldest_lease_age_seconds`. `/all/` sums counts
and takes the oldest live age across accessible families.

#### Get Lease Resource Detail
```
GET /api/v1/lease/realms/{realm}/areas/{area}/resources/{resource}
```
`active_leases` counts only leases currently tracked in memory for this
resource. It resets on disconnect cleanup and broker restart.

**Response**:
```json
{
  "realm": "prod",
  "area": "locks",
  "resource": "job-executor",
  "active_leases": 1,
  "oldest_lease_age_seconds": 42
}
```

#### Search Active Leases And Waiters
```
GET /api/v1/{route_family}/lease/search?realm={realm}&area={area}&resource={resource}&owner={owner}&state={state}&limit={limit}
```
`acquired_at` and `expires_at` describe the current in-memory lease window only.
Leases run on the broker's monotonic clock, so both dates move if its wall clock
is corrected, while the lease itself is unaffected.
Fencing tokens are valid only within the running broker process and reset after
restart. This route requires a concrete route family.

**Response**:
```json
{
  "route_family": 1,
  "limit": 100,
  "items": [
    {
      "route_family": 1,
      "realm": "prod",
      "area": "locks",
      "resource": "job-executor",
      "state": "owned",
      "owner_id": "worker-1",
      "owner_session_id": "12345",
      "expires_at": "2026-01-31T10:35:00Z",
      "acquired_at": "2026-01-31T10:30:00Z",
      "renewals": 5,
      "pending_waiters": 0
    }
  ]
}
```
#### Lease Statistics
```
GET /api/v1/lease/stats
```
These values are point-in-time in-memory counts for the running broker process and should not be interpreted as durable recovery state.

**Response**:
```json
{
  "leases_active": 18,
  "leases_acquired_total": 8456,
  "leases_expired_total": 342,
  "operations_per_second": 5
}
```
### Schedule Domain
Schedule definitions and pending fire claims are durable and authoritative. Definitions are preloaded into per-family Schedule actors during broker boot, so admin schedule views reflect persisted state before schedule-domain traffic reaches that family. `last_run` is the latest acknowledged live handoff timestamp, and `executions_total` counts acknowledged live handoffs. These fields do not imply consumer acknowledgement, retry or execution guarantees, or a historical event log. Subscriptions and consumer delivery remain live session-scoped behavior.

Schedule delivery metrics cover two different boundaries. A notification handoff is accepted when
the in-process router accepts it; this is not a consumer acknowledgement or durable-delivery proof.
`notify_failures` counts router handoff rejections, while `ack_failures` counts failures to persist
the Schedule-owned claim acknowledgement after handoff attempts. Read the two independently.

The admin `runScheduleNow` action is an ephemeral live handoff. A `503` reply
timeout says the outcome may be unknown, so inspect consumers before trying
again. An enqueue rejection or disconnected reply channel is also a `503`, but
is reported as its own cause rather than inferred from message wording.

The Schedule resource list reports enabled definitions as `schedules_active`,
durable `pending_claims`, and the earliest enabled `next_run`. Disabled-only
resources remain listed with a null `next_run`; pending-only resources are also
included. `/all/` sums counts and selects the earliest enabled run across
accessible families.

#### Get Schedule Resource
```
GET /api/v1/schedule/realms/{realm}/areas/{area}/resources/{resource}
```
**Response**:
```json
{
  "realm": "prod",
  "area": "jobs",
  "resource": "cleanup",
  "enabled": true,
  "cron": "0 2 * * *",
  "next_run": "2026-02-01T02:00:00Z",
  "executions_total": 0
}
```

If multiple operations exist under the same resource, `cron` is omitted and `next_run` is the earliest next durable fire among that resource's persisted schedules.
