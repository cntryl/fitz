### Queue Domain (Work Delivery With Buffered Persistence)

**Purpose:** FIFO-ish message queues with leasing and visibility timeouts.

Writes are always buffered: the broker answers once a change is in its local
log, and storage syncs the log in the background. A crash can lose the enqueues,
ACKs, and ID reservations that were accepted just before it. Lost ACKs can cause
redelivery and lost reservations can permit ID reuse. Producers must regenerate
missing work, and consumers must tolerate duplicates.

#### Queue names

Use a fixed set of queue names, not one for each job or user. Put what differs
into the message.

Storage keeps two small rows for every name that ever had a message, also when
the queue is empty: a counter, so that message IDs do not repeat, and an index
row. They do not expire, and no command removes them. Their size is
`2 x (realm + area + resource) + 56` bytes for each name, without the overhead
of the storage (calculated). For 100,000 names of 40 bytes that is about 14 MB.
The broker reads all these rows at each start, so the start gets slower with
every name that was ever used.

#### Retry limit and dead letters

Set `FITZ_QUEUE_MAX_ATTEMPTS` to a positive `u32` integer to limit reservation
assignments for every broker-managed queue, across all realms and route
families. Omission preserves unlimited retries. Zero, empty, malformed, and
out-of-range values fail startup. The setting is read at startup.

Only RESERVE increments attempts, once per assigned message. NACK and
visibility timeout do not increment it. With a limit of `3`, the third
reservation can complete successfully; if that reservation is NACKed or
expires, its message enters the DLQ with count `3`. Ready backlog already at
or above the current limit enters the DLQ before another grant, including
after restart with a lower configured limit. EXTEND changes only the live
visibility deadline. Disconnect and undelivered-response cleanup release the
reservation; the next RESERVE increments attempts and checks the limit.
Reservation counters are written in one buffered transaction per RESERVE
batch before live tokens are granted. If storage does not confirm that write,
RESERVE returns an error and no worker gets the messages. The broker takes
these attempts back once it knows the outcome. They still count if the write
landed and the broker restarts, or the queue leaves memory, before the next
RESERVE of the message.

RESERVE moves a message that it cannot deliver to the DLQ first. If storage
refuses that write or an expiry cleanup, RESERVE returns the live messages
that it already has. If it has none, it returns ERR_BUSY instead of an empty
answer. Nothing was reserved, and the client can retry. A RESERVE with a wait
keeps waiting and returns ERR_BUSY if its last attempt was refused or its scan
is incomplete when the wait ends.

Dead-letter records and their attempt counts have the same buffered
persistence as other Queue state. Only transitions that reached persistent
storage can recover after restart; a crash may lose an attempt increment or
dead-letter transition. Disabling the limit leaves existing dead letters in
place. Other dead-letter reasons, such as a body too large for a RESERVE
response, remain available independently of this setting.

Use the existing admin endpoints with an explicit route family:

- Inspect: `GET /api/v1/{family}/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters`.
- Replay: `POST /api/v1/{family}/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters/{message_id}/replay`.
- Purge: `DELETE /api/v1/{family}/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters/{message_id}`.

Replay returns the same message to ready state and resets its attempt count
to zero. Its next reservation is attempt `1` and receives a fresh lease token.
The RESERVE core payload stays unchanged; this setting does not require
client-visible attempt metadata. Future optional metadata uses the Wire 3
extension registry.

#### Message and DLQ retention

`FITZ_QUEUE_MESSAGE_TTL_DAYS` sets the default message lifetime in whole
days. `FITZ_QUEUE_DLQ_TTL_DAYS` sets retention after entering the DLQ in
whole days. Each accepts an integer from `1` through `4294967295`.
Absent means no limit. Invalid values fail startup. See the
[environment reference](../../user-guides/vars.md#migrating-renamed-settings) for the
older day-based keys.

A publisher can override the message lifetime in **hours** using Wire 3
ENQUEUE extension field `1` (`ttl_hours`, positive `u32 BE`, exactly 4 bytes).
This requires negotiated capability `1` (`queue_message_ttl`). The override
replaces the configured message default. Absence uses that default, and a
core-only ENQUEUE remains byte-for-byte unchanged.

The original message expiry is fixed at publish time, including any initial
delay. While in the DLQ, the effective expiry is the earlier of:

- The original publish expiry, when present.
- The DLQ entry time plus the configured DLQ lifetime, when present.

Use the sole deadline if only one exists. With neither, retention is unlimited.
RESERVE, NACK, EXTEND, restart, and replay never restart the publish lifetime.
Replay before expiry leaves the DLQ and restores the remaining original
message lifetime; an already expired message cannot be replayed. TTL also
applies to delayed and inflight messages. Token operations on an expired
message return message-not-found.

Fitz writes remaining TTL to Midge for headers, bodies, and individual delayed
or DLQ index rows. Midge expires these independently of broker maintenance;
physical reclamation follows compaction. Shared index bookkeeping is cleaned
in bounded passes or lazily during access. No TTL, attempt count, or timestamp
is added to the RESERVE response core.

Expired messages cannot strand a waiting worker. When a bounded read finds
only expired messages at the head of a queue, runtime sweeps remove them in
bounded steps. As soon as a live message is at the head, waiting reserves get
it, and subscribers get another NOTIFY.
Delayed messages are promoted in visibility order, with enqueue order breaking
equal-deadline ties. Reservation timers likewise process the earliest deadline
first. Maintenance bounds stale timer storage as messages expire or leave
their reservation.

#### NACK (210)

Requires negotiated capability `2` (`queue_nack`). NACK means processing is not
complete and this worker relinquishes its current reservation. It preserves
the body and attempt count. A zero visibility delay makes work ready now; a
positive delay defers the next worker. Only a current session owner with the
current live token may change the message. The first successful NACK for a
reservation wins; duplicate retries return success without changing its delay
or touching any newer reservation. This deduplication is ephemeral and does
not survive a broker restart. See [Repeated COMPLETE and NACK](#repeated-complete-and-nack).

```
[u32 BE] route_len
[bytes]  route
[u64 BE] message_id
[u64 BE] inflight_token
[u64 BE] visibility_seconds (0 for immediate availability)
Response (status=0):
  [u8] 0
```

Errors use the common envelope. Stale tokens, wrong owners, expired
reservations, and overflowing delays do not relinquish a newer reservation.
At the configured attempt limit, NACK enters the DLQ instead of permitting
another worker. Its deadline still uses the earlier applicable TTL.

#### Message Types

| Type | Name        |
| ---: | ----------- |
|  200 | ENQUEUE     |
|  202 | RESERVE     |
|  203 | EXTEND      |
|  204 | COMPLETE    |
|  207 | SUBSCRIBE   |
|  208 | UNSUBSCRIBE |
|  209 | NOTIFY      |
|  210 | NACK        |

#### ENQUEUE Request

```
[u32 BE]  route_len
[bytes]   route (e.g., "queue://realm/area/resource")
[u32 BE]  body_len
[bytes]   body
[u8]      has_delay
[u64 BE]  delay_seconds (if present)
Response (status=0):
  [u8]     0
  [u64 BE] message_id
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### RESERVE Request

```
[u32 BE]  route_len
[bytes]   route (concrete route or whole-segment wildcard pattern capable of matching 3 segments)
[u64 BE]  lease_seconds
[u8]      has_batch_size
[u32 BE]  batch_size (if present, 1 to 1024; default 1)
[u8]      has_wait_seconds
[u64 BE]  wait_seconds (if present)
Response (status=0):
  [u8]     0
  [u32 BE] lease_count
  [repeat for each lease when the request route is concrete]
    [u64 BE] message_id
    [u64 BE] lease_token
    [u32 BE] body_len
    [bytes]  body
  [repeat for each lease when the request route contains a wildcard]
    [u32 BE] concrete_route_len
    [bytes]  concrete_route
    [u64 BE] message_id
    [u64 BE] lease_token
    [u32 BE] body_len
    [bytes]  body
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

Concrete RESERVE responses retain the established route-less item encoding, so
existing concrete-route clients remain wire compatible. A wildcard RESERVE
response uses the routed item encoding because one batch can contain several
queues. Clients MUST select the decoder from the outbound request: if its route
contains a whole-segment wildcard, decode `concrete_route` before each item and
use that route for EXTEND and COMPLETE. Wildcard reservation supports `*` and
`**` as complete segments, including unknown realm, area, or resource segments.

The broker bounds each RESERVE response to one message under `max_message_bytes`,
including the 15-byte header. ENQUEUE and batch admission reject bodies that
could not fit a wildcard RESERVE at that configured limit, before storing them.
Queue has no fixed 64 KiB body ceiling. If a previously stored message
cannot fit even an otherwise empty concrete response, the broker moves it
to dead-letter state with reason
`reserve_response_too_large` and
continues reserving later work. A message that fits an empty response but not
the remaining bytes of a partial batch stays ready for the next RESERVE
response. A previously stored body that fits a concrete response but not the
wildcard metadata overhead remains ready for a concrete reserve.

A session that negotiated capability `5` can get a `trace_contexts` extension
field with the trace context that each message was enqueued with. It never
changes which messages are returned. Consumers should link their span to it, not
continue the trace. See
[stored trace contexts](extension-registry.md#stored-trace-contexts).

#### EXTEND Request

```
[u32 BE]  route_len
[bytes]   route
[u64 BE]  message_id
[u64 BE]  lease_token
[u64 BE]  lease_seconds
Response (status=0):
  [u8]     0
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### COMPLETE Request

```
[u32 BE]  route_len
[bytes]   route
[u64 BE]  message_id
[u64 BE]  lease_token
Response (status=0):
  [u8]     0
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### Requests Without a Valid Lease

COMPLETE, EXTEND, and NACK need the session's current lease. Without it, they
change nothing and return:

| Situation | Code |
|---|---|
| The session has a lease on the message, but the token is a different one | 4050 |
| The queue has never assigned the `message_id` | 4050 |
| The message is still in the queue, but the session's lease ended, or it never had one. The message may be redelivered, or another worker may have it | 4051 |
| The message is gone: completed, dead-lettered, expired, or purged | 4052 |

A broker restart ends all leases. It can also skip message IDs; a skipped ID
returns 4052.

##### Repeated COMPLETE and NACK

A repeated COMPLETE or NACK from the same session with the same token returns
success again. The broker remembers successful requests for five minutes, at
most 65,536 per route family; the oldest make room for new ones. After that, a
repeated request returns an error from the table above. Failed requests are not
remembered.

#### Changes That Storage Does Not Confirm

Storage may fail to confirm a change. The request then returns
ERR_BACKEND_ERROR (4006) or ERR_TIMEOUT (4007), and the change may take effect,
even some time later. The queue is closed until storage has settled the change
and the broker has read the queue again. This usually takes less than a second.
If storage is stuck, the queue stays closed until storage works again, and
usually ten seconds longer at most. Meanwhile:

- ENQUEUE, COMPLETE, NACK, and a RESERVE of this queue without a wait return
  ERR_BUSY (4005). They changed nothing, so the client can retry.
- EXTEND still works, and leases still end at their time.
- A waiting RESERVE keeps waiting and is tried again when the queue opens. A
  wildcard RESERVE takes messages from other queues, but one that is running
  while a queue closes stops there and returns what it has, or ERR_BUSY.
- A RESERVE that finds no message returns ERR_BUSY instead of an empty answer,
  also when its wait ends, because the closed queue may have one.

When the queue opens again and has ready messages, every subscriber gets a
NOTIFY, even one that knew about them already.

Leases on other messages of the queue stay valid. What happens to the lease of
the request without a confirmed outcome depends on the request:

- COMPLETE: the worker keeps its lease unless the change took effect. It can
  repeat the COMPLETE, which returns 4052 if the message is gone.
- NACK: the lease ends in any case. The message is redelivered, but its delay
  may not apply.

If storage has not confirmed changes to more than 64 queues of a route family,
every queue of the family is closed, and EXTEND returns ERR_BUSY too.

#### Error Codes (4xxx range)

- 4050 = ERR_INVALID_TOKEN
- 4051 = ERR_INFLIGHT_EXPIRED
- 4052 = ERR_MESSAGE_NOT_FOUND
- 4053 = ERR_QUEUE_NOT_FOUND
- 4005 = ERR_BUSY
- 4008 = ERR_BAD_REQUEST
- 4006 = ERR_BACKEND_ERROR
- 4007 = ERR_TIMEOUT (accepted, outcome indeterminate)
- 4001 = ERR_UNAUTHORIZED
- 4003 = ERR_INVALID_SUBSCRIPTION_PATTERN
- 4004 = ERR_SUBSCRIPTION_LIMIT

`ERR_TIMEOUT` (4007) preserves the deadline failure class for accepted Queue
mutations. Its effect is INDETERMINATE: the write may have applied, so retry
only when the operation is idempotent or after verifying its outcome.

#### Queue SUBSCRIBE (207)

Subscribe to queue availability notifications for a route pattern.

```
[u32 BE]  route_pattern_len
[bytes]   route_pattern (supports * and ** wildcards)
Response (status=0):
  [u8]     0                    // status: success
  [u8]     1                    // has_subscription_id flag (always 1 for success)
  [u64 BE] subscription_id
Response (status=1):
  [u8]     1                    // status: error
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

**Wire Format Note:**
The success response uses the "optional u64" encoding pattern: a 1-byte flag followed by the value if present. For SUBSCRIBE success responses, the flag is always `1` (has value), followed by the `subscription_id` as a big-endian u64.

**Pattern Examples:**
- `queue://realm/area/resource` — specific resource availability
- `queue://realm/area/*` — area-level (all resources in area)
- `queue://realm/**` — realm-level (all areas and resources in realm)
- `queue://*/area/resource` — the same concrete area and resource in any realm

**Semantics:**
- Subscriptions are **session-scoped** — all subscriptions are lost on disconnect
- Idempotent: re-subscribing to the same pattern returns the same `subscription_id`
- Server tracks subscriptions by `(session_id, route_pattern)` tuple
- `*` matches exactly one segment and `**` matches zero or more complete segments
- The scheme must be `queue://`, segments must be non-empty, wildcards must be
  whole segments, and the pattern must be capable of matching a concrete
  three-segment Queue route; invalid SUBSCRIBE or UNSUBSCRIBE input returns 4003
- A session may retain at most 1,024 registrations total and 128 wildcard
  registrations. A duplicate is checked before either limit; overflow returns
  4004
- Matching is isolated by `RouteFamily`. Overlapping registrations remain
  independent and exact registrations have no precedence
- Notifications are sent when messages become available in matching queues.
  This includes messages that return to a queue because a lease or a delay
  ended, and queues that are only in storage, for example after a restart
- After SUBSCRIBE, the subscriber gets one NOTIFY for each matching queue that
  has ready messages already. For a pattern that matches many queues, they are
  spread over a longer time and wait while the client's inbox is full
- While a queue has ready messages, further messages cause no NOTIFY. A worker
  should therefore reserve until a RESERVE returns nothing. Only a queue that
  was closed because of an unconfirmed change is announced again

#### Queue UNSUBSCRIBE (208)

Unsubscribe from queue availability notifications.

```
[u32 BE]  route_pattern_len
[bytes]   route_pattern
Response (status=0):
  [u8]     0
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

**Design Notes:**
- Client sends the original pattern string used in SUBSCRIBE
- Idempotent: unsubscribing a non-existent pattern returns success

#### Queue NOTIFY (209) — Server to Client

Server pushes a queue availability notification to a subscriber.

```
[u64 BE]  subscription_id
[u32 BE]  route_len
[bytes]   route (exact resource route, not subscription pattern)
[u64 BE]  ready_messages
[u64 BE]  delayed_messages
[u64 BE]  inflight_messages
```

The three counters are a point-in-time snapshot of the queue when it became
ready. They are hints, not reservations; another consumer may reserve the
work first.

**Client Handling:**
- Client looks up `subscription_id` in local subscription map
- Invokes registered handler(s) with the exact route and counters
- Notifications indicate message availability (consumer should RESERVE)

#### Usage Example

**Recommended User-Facing API:**

```python
# Producer: Sequential enqueues to SAME queue
msg_id_1 = client.queue_enqueue(
    route="queue://prod/app/tasks",
    body=b"task_1",
    delay_seconds=0
)
msg_id_2 = client.queue_enqueue(
    route="queue://prod/app/tasks",
    body=b"task_2",
    delay_seconds=0
)

# Producer: Parallel enqueues to DIFFERENT queues
# Both complete independently and concurrently
msg_tasks = client.queue_enqueue(
    route="queue://prod/app/tasks",
    body=b"task_payload"
)
msg_events = client.queue_enqueue(
    route="queue://prod/app/events",
    body=b"event_payload"
)
# Both msg_tasks and msg_events complete in parallel

# Consumer: Reserve, process, complete
leases = client.queue_reserve(
    route="queue://prod/app/tasks",
    lease_seconds=30,
    batch_size=5
)

for lease in leases:
    try:
        process_task(lease.body)
        # Complete includes route for self-contained operation
        client.queue_complete(
            route=lease.route,
            message_id=lease.message_id,
            lease_token=lease.lease_token
        )
    except ProcessingError:
        # Let lease expire, message returns to queue
        pass
```

**Wire Protocol:**

Every operation includes route:

- `ENQUEUE`: `[route_len][route][body_len][body][...]`
- `RESERVE`: `[route_len][route][lease_seconds][...]`
- `COMPLETE`: `[route_len][route][message_id][lease_token]`

#### Semantics

- **Route-Carrying Operations**: Every request includes its selector or concrete queue route. Wildcard RESERVE items also return their matched concrete route; concrete RESERVE items retain the established route-less response and use the request route. The broker still maintains live lease ownership in memory for the running process
- **Wildcard Reservation**: RESERVE accepts exact routes and whole-segment `*`/`**` patterns capable of matching a concrete three-segment queue route. Matching is isolated by `RouteFamily` and persisted queue routes are discovered after broker restart. The number of matching queues is not limited. Matching queues with ready messages take turns: the one that was served longest ago comes first. A queue whose next message does not fit behind the messages already in an answer keeps its turn and comes first in the next one. If the broker first has to remove expired messages from many queues, the answer can take a few seconds, also without a requested wait. If it cannot look at every queue in time, it returns ERR_BUSY; nothing was reserved, and the client can retry.
- **At-Least-Once**: Messages delivered until completed; expired inflight reservations requeue them
- **FIFO-ish**: Generally delivered in enqueue order; leasing can cause out-of-order
- **Visibility Timeout**: Reserved messages are invisible to other consumers until expiry
- **Token Binding**: Complete/Extend require both message_id and inflight_token
- **Persistence**: Queue writes are always buffered. A crash can lose enqueues, ACKs, and other mutations that were accepted just before it; lost ACKs can cause redelivery. There is no fixed limit on how long a write can stay unsynced. Live inflight reservations and tokens do not survive restart. Unpersisted ID reservations can also be lost, so an ID accepted just before a crash can be reused afterward.

##### Opaque Server-Generated IDs

**`message_id` and `inflight_token` are server-generated opaque `u64` values:**

- Clients MUST NOT generate, predict, or cache these values
- Clients MUST treat them as opaque cookies
- `message_id`: Unique identifier assigned at ENQUEUE time
- `lease_token`: Ephemeral fencing token generated at RESERVE time for one live lease instance only
- `lease_token` becomes invalid after COMPLETE, lease expiry, disconnect cleanup, or broker restart
- Sending a `message_id` that was never assigned, or a wrong `lease_token`: ERR_INVALID_TOKEN
- Sending a lease that ended: ERR_INFLIGHT_EXPIRED while the message is still in the queue, ERR_MESSAGE_NOT_FOUND afterwards. See [Requests Without a Valid Lease](#requests-without-a-valid-lease)

##### RESERVE Long Polling

**`wait_seconds` behavior:**

- `batch_size` must be 1 to 1024. Other values return ERR_BAD_REQUEST at once
- If messages available: Return immediately (up to `batch_size`)
- If no messages available:
  - `wait_seconds=0` or omitted: Return empty immediately
  - `wait_seconds>0`: Block up to `wait_seconds` waiting for message
    - Returns as soon as message available. Waiting requests on the same queue are served in the order in which they arrived
    - Returns empty at the deadline if the queues were checked and no message was available.
    - Returns ERR_BUSY if the last attempt encountered a storage refusal or the scan is incomplete.
- Long polling pattern: Set `wait_seconds=30`, client loops

#### Acceptance Tests

- enqueue/reserve/complete cycle
- lease expiry returns message to ready queue
- extend lease delays expiry
- complete with wrong token fails
- reserve with batch_size returns up to that many
- multiple consumers can reserve from same queue

### RPC Domain (Request/Response & Streaming)

**Purpose:** Request/response with session-derived caller routing and optional streaming.

#### Message Types

| Type | Name               | Direction       |
| ---: | ------------------ | --------------- |
|  300 | SUBSCRIBE_WORKER   | Client → Server |
|  301 | UNSUBSCRIBE_WORKER | Client → Server |
|  302 | REQUEST            | Client → Server (sync: client sends request, broker delivers to worker) |
|  303 | RESPONSE           | Server ↔ Client (sync or async: worker sends response(s) back to caller) |
|  304 | RPC_CANCEL         | Client → Server (caller cancel; worker cleanup ACK) |
|  305 | RPC_LIFECYCLE      | Server → Client (cancellation signal or result) |

Message types 304 (`RPC_CANCEL`) and 305 (`RPC_LIFECYCLE`) carry deadline cancellation; see [RPC deadlines and cancellation](../../development/rpc-cancellation-lifecycle.md). Fitz has no other RPC ACK frame.

#### SUBSCRIBE_WORKER Request

```
[u32 BE]  worker_route_len
[bytes]   worker_route
[u32 BE]  max_concurrent (must be 1..=1024)
[u8]      flags (bit 0: the worker accepts cancellation controls and remaining budgets; other bits MUST be 0)
Response (status=0):
  [u8]     0
  [u32 BE] data_len
  [bytes]  data (empty)
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

A session that subscribes to the same `worker_route` again keeps its one
registration; `max_concurrent` and `flags` take the new values for calls
delivered from then on. Raising `max_concurrent` releases waiting calls at once.
Lowering it below the number of running calls leaves those calls alone and holds
back new ones until enough have ended.

#### UNSUBSCRIBE_WORKER Request

```
[u32 BE]  worker_route_len
[bytes]   worker_route
Response (status=0):
  [u8]     0
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### REQUEST Request (Client sends to server)

```
[16 bytes] correlation_id (UUID, big-endian)
[u32 BE]   route_len
[bytes]    route
[u32 BE]   body_len
[bytes]    body
[u8]       has_budget (0 or 1)
[u32 BE]   remaining_budget_ms (if has_budget=1; 0..=86,400,000)
```

`correlation_id` is always exactly 16 bytes (UUID), with no length prefix.
A caller that states no budget gets the broker's default request timeout.
The delivery to the worker always carries a budget, so a REQUEST with
`has_budget=0` grows by the 4 bytes of `remaining_budget_ms`. It must be at
least 4 bytes smaller than the broker's message size limit; a REQUEST with
`has_budget=1` may use the whole limit.
Successful REQUEST submission produces **no immediate broker success frame**.
Every deliverable broker admission or domain failure for a REQUEST with a
readable UUID is one terminal
RESPONSE (303), decoded with the RESPONSE layout below: the same UUID,
`sequence=0`, `stream_end=1`, and a standard RPC error body
`[u8 status=1][u16 BE code][u8 class][u8 effect][u32 BE message_len][message UTF-8]` in its
length-prefixed `body`. This applies before and after enqueue; a client must
match the UUID, not the REQUEST message type or arrival order. RPC `RESPONSE`
frames carry header correlation 0 whatever correlation the caller put on its
`REQUEST`. RPC's UUID is its sole reply identity.

| Failure stage | Frame and body | Outcome and retry rule |
| --- | --- | --- |
| Ingress permission denied | terminal 303, code 6001, `unauthorized: permission denied` | Not enqueued; authorization is fatal until permissions change. |
| Ingress mailbox backpressure exhausted | terminal 303, code 6005, `domain at capacity: request was not accepted, retry with backoff` | Never enqueued; safe to retry deliberately with backoff. |
| Enqueued dispatch reply timed out | terminal 303, code 6007, `domain timeout: request outcome unknown, do not blindly retry` | Domain may still execute; indeterminate. No blind retry. |
| The selected worker's outbound queue is full | none if there is room to wait | The broker queues the call before trying another worker. Its deadline keeps running, and the worker stays connected. |
| Waiting would exceed the call count or the family’s 64 MiB limit for waiting bodies, routes and trace contexts | terminal 303, code 6005 | The call was not given to a worker. Safe to retry with backoff. |
| Domain unavailable at dispatch | terminal 303, code 6006, `domain unavailable: request could not be completed` | Actor may have partially applied the request; treat as indeterminate. |
| Domain decoded the REQUEST but rejected it | terminal 303, domain-specific RPC code and message (for example 6051, `No workers registered for route`) | One terminal rejection; retry only if that code and the application operation permit it. |
| REQUEST fits the message size limit, but its delivery to a worker would not | terminal 303, code 6008, `RPC request with its remaining budget exceeds the message size limit` | Never delivered to a worker (effect not applied). Send a smaller body, or state a budget. |
| Broker failed while handling calls of this route family | terminal 303, code 6006, `RPC handling failed for this route family; the call may have run` | Every waiting call of the family ends this way; a worker may have run it. Indeterminate. |

A REQUEST with a readable UUID whose payload cannot be decoded receives
terminal 303/code 6008. When the payload decodes and only its route is wrong
(another scheme, a wildcard, an empty segment), the code is 6002. Neither is
enqueued. Without all 16 UUID bytes, the broker cannot identify a terminal RPC
reply and closes the session.
If the caller session or inbox has already disappeared, the broker cannot
deliver a terminal reply; the caller treats that connection loss as an
indeterminate outcome, not as a retryable rejection.
See the [wire-format migration guide](../../operations/migration-guide-older.md) for
mixed-version and upgrade requirements.

#### REQUEST Delivery (Server forwards to worker)

When the broker selects a worker for an incoming REQUEST, it delivers the same REQUEST frame (MessageType=302) to the worker's connection. The worker receives:

```
[16 bytes] correlation_id (UUID; the caller's, or a fresh dispatch UUID for a worker that accepts cancellation)
[u32 BE]   route_len
[bytes]    route (the target route)
[u32 BE]   body_len
[bytes]    body
[u8]       1 (has_budget; always present on delivery)
[u32 BE]   remaining_budget_ms (the broker's remaining budget for this call; 4 bytes that a REQUEST without a budget did not have)
```

The worker MUST use `correlation_id` when sending RESPONSE frames back. The broker forwards RESPONSE frames to the caller currently associated with that in-memory pending request.

#### RESPONSE (From worker to caller via broker)

```
[16 bytes] correlation_id (UUID, big-endian)
[u64 BE]   sequence
[u8]       flags (bit 0x01 means stream_end)
[u32 BE]   body_len
[bytes]    body
```

**Design Note:** `stream_end` is bit `0x01` in the RESPONSE (303) flags byte, not a separate user frame type. It indicates whether this RESPONSE frame is the last one for that correlation_id. A valid terminal response releases pending state and worker credit; [Cancellation and capacity](../../development/rpc-cancellation-lifecycle.md#cancellation-and-capacity) lists the other ways a call ends.

**Errors:** The broker does not acknowledge a RESPONSE. It answers one only when it cannot use it. A RESPONSE for a call it does not know is answered with a terminal 303, code 6052, that carries the UUID of the call. A RESPONSE that cannot be decoded is answered with a 303 whose payload is the plain error envelope, code 6008, without the RESPONSE fields. The session stays open.

**Overload:** The broker never answers a RESPONSE with BUSY. When it is busy it waits up to 5 seconds to take the frame. It handles no later frame of that connection meanwhile, but it keeps reading them into the connection's buffer. If the broker still cannot take the frame after 5 seconds, or the buffer fills up before that, it closes the worker's connection, and the callers of the worker's running calls receive 6050. The same applies to a cleanup acknowledgment (304, kind 3).

#### Usage Example

**Recommended User-Facing API (WorkerSubscription Object):**

```python
# Client connects
client = FitzClient.connect_tcp("127.0.0.1:4091", jwt_token)

# SUBSCRIBE_WORKER returns a WorkerSubscription object
worker = client.rpc_subscribe_worker(
    worker_route="rpc://prod/app/compute/run",
    max_concurrent=32
)

# Worker: Handle incoming requests through subscription
for request in worker.receive_requests():
    result = process_request(request.body)
    # Slim response method - worker_route stored internally
    worker.respond(
        correlation_id=request.correlation_id,
        body=result,
        stream_end=True
    )

# Slim unsubscribe method
worker.unsubscribe()

# Caller: Send request and wait for response (stateless)
correlation_id = generate_uuid()
responses = client.rpc_request(
    route="rpc://prod/app/compute/run",
    correlation_id=correlation_id,
    body=b"request_payload"
)
for response in responses:
    if response.stream_end:
        break
```

**WorkerSubscription Object Implementation:**

```python
class WorkerSubscription:
    def __init__(self, client, worker_route):
        self._client = client
        self._worker_route = worker_route  # Stored internally

    def unsubscribe(self):
        """Slim API - worker_route hidden from user"""
        # Wire protocol: packs worker_route
        return self._client._send_rpc_unsubscribe_worker(
            self._worker_route  # ← Sent on wire
        )

    def receive_requests(self):
        """Receive RPC requests for this worker"""
        # Filter incoming REQUEST frames by worker_route
        return self._client._receive_rpc_requests(self._worker_route)

    def respond(self, correlation_id, body, sequence=0, stream_end=True):
        """Send response - simplified API"""
        return self._client._send_rpc_response(
            correlation_id,
            sequence,
            body,
            stream_end
        )
```

**Wire Protocol (what actually happens):**

Every operation includes full context:

- `SUBSCRIBE_WORKER`: `[worker_route_len][worker_route][max_concurrent][flags]`
- `UNSUBSCRIBE_WORKER`: `[worker_route_len][worker_route]`
- `REQUEST`: `[16 bytes correlation_id][route_len][route][body_len][body][has_budget][remaining_budget_ms?]`
- `RESPONSE`: `[16 bytes correlation_id][sequence][flags][body_len][body]`

**Key Points:**

- User calls `worker.unsubscribe()` - simple, no route repetition
- Internally, client packs `[worker_route]` on wire
- `correlation_id` is fixed 16 bytes (UUID) - no length prefix
- Worker credit is explicit on subscribe through `max_concurrent`
- Pattern: Same as KV Transaction, Stream Session, and Notice Subscription objects

#### Semantics

- **Self-Contained Operations**: Every SUBSCRIBE/REQUEST includes full route information
- **Correlation**: UUID links a live in-flight request to its responses (client-generated)
- **Streaming**: Multi-frame responses have incrementing `sequence` and `stream_end` flag
- **Acceptance**: Successful REQUEST submission is silent; immediate failures return errors
- **Credit**: Worker capacity is bounded by `max_concurrent`. A delivered
  terminal response releases one unit. If the call ends for its caller first
  (cancel, disconnect, deadline, or a response stream that cannot continue), a
  worker that accepts cancellation is told to stop, and the unit stays reserved
  until its cleanup acknowledgment or worker-session cleanup; a late terminal
  response or unregister operation does not release it. An acknowledgment that
  arrived before the call ended counts, so the unit is then released at once.
- **Backpressure**: calls wait while no worker has both free credit and room in its
  outbound queue. The broker returns ERR_BUSY if the waiting count or byte limit would be exceeded.
- **Ordering**: Responses delivered in sequence order
- **Single-Worker Assignment**: Each accepted request is assigned to at most one live worker while tracked in memory

##### Worker Selection & Load Balancing

**Multiple workers on same route:**

- Server selects the first available worker credit before fanning out to another worker
- This is not least-connections or load-aware routing
- A worker whose outbound queue has no room for a call is passed over. It is
  offered calls again when it finishes one, or after about 250 ms
- Clients should register multiple workers for horizontal scaling

**If all workers are busy, or their outbound queues are full:**

- Server queues request (up to backpressure limit)
- A queued request keeps its deadline and ends with ERR_TIMEOUT if that passes
- Returns ERR_BUSY if queue full
- Client should implement retry with backoff

**Worker failure:**

- If worker disconnects during request: ERR_WORKER_NOT_FOUND
- Caller receives timeout after configured interval (default 30s)
- Broker restart or reconnect does not recover worker registrations or replay pending requests

##### Cooperative cancellation and remaining budgets

Cancellation controls and remaining budgets are base protocol. A worker
declares in the SUBSCRIBE_WORKER `flags` byte (bit 0) that it accepts
cancellation controls; a caller MAY state a remaining budget on REQUEST; and
every worker receives the broker's remaining budget on REQUEST delivery.
Budgets range from 0 to 86,400,000 milliseconds; queueing and local elapsed
time deduct from them without relying on wall clocks.
For supporting workers, the broker assigns a fresh opaque dispatch UUID in the
existing worker request correlation field. Worker responses, cancellation
signals and cleanup ACKs use that invocation UUID; the broker restores the
caller UUID in caller-facing responses. This separates reused caller IDs from
delayed controls or response frames belonging to earlier executions.

`RPC_CANCEL` 304 carries caller cancellation or worker cleanup acknowledgment;
`RPC_LIFECYCLE` 305 carries worker cancellation signals or caller results. Only
the originating caller session in its route family can cancel a correlation.
Unknown and unauthorized cancellation return the same status. Live correlation
IDs remain unique within a family under the existing request contract; the
same UUID can be used independently in another family. Duplicate cancellation
does not renew the grace period or forward multiple worker signals.

See [RPC deadlines and cancellation](../../development/rpc-cancellation-lifecycle.md)
for exact framing, validation, actor-order races, legacy fallback, cleanup
acknowledgment, five-second configurable grace, and explicit A → B → C SDK
links. Cancellation, timeout, and transport closure after dispatch may leave
side effects completed or continuing. They never roll back work or authorize
automatic retry. A forwarded cancellation result confirms broker signal
routing, without confirming that a remote handler stopped.

#### Error Codes (6xxx range)

| Code | Name | Meaning | Client Guidance |
| ---: | --- | --- | --- |
| 6007 | ERR_TIMEOUT | The request budget or broker timeout expired before completion, including while queued | Retry with backoff only if the operation is safe to retry; timeout alone does not prove that work was never dispatched |
| 6050 | ERR_WORKER_NOT_FOUND | The assigned worker disconnected or unregistered before completion; effect INDETERMINATE | The worker may have applied the operation. Retry only idempotent work or verify its outcome first |
| 6005 | ERR_BUSY | Too many calls wait for a worker | Retry with exponential backoff and jitter |
| 6051 | ERR_ROUTE_NOT_REGISTERED | No live worker is registered for the route | Retry with backoff after allowing workers to register |
| 6052 | ERR_CORRELATION_NOT_FOUND | Response, ACK, or cancellation referenced an unknown or finished correlation | Treat the correlation as invalid or finished; do not blindly retry the same correlation |
| 6053 | ERR_RPC_INVALID_SEQUENCE | Worker response chunks were out of sequence; the worker may have applied the operation | Retry only idempotent work or verify the outcome first |
| 6054 | ERR_RPC_DUPLICATE_CORRELATION | Caller reused a correlation ID that is still live | Fatal for the current correlation; retry only with a fresh correlation ID if the operation is safe to retry |
| 6055 | ERR_RPC_WRONG_WORKER | Response or ACK came from a worker that does not own the request | Fatal for the current correlation; do not retry the same correlation |
| 6001 | ERR_UNAUTHORIZED | Permissions do not allow this RPC operation | Fatal until credentials or permissions change |
| 6006 | ERR_BACKEND_ERROR | Backend failure while handling the RPC | Inspect the error text; retry only if the operation is safe to retry |
| 6008 | ERR_BAD_REQUEST | The payload cannot be decoded: a truncated field, trailing bytes, a budget out of range, or an unknown flag | Fatal for this request; correct the encoding |
| 6002 | ERR_INVALID_ROUTE | An RPC call route is malformed, names another scheme, or contains a wildcard | Correct the call to use a concrete `rpc://` route |
| 6003 | ERR_INVALID_SUBSCRIPTION_PATTERN | A worker registration has the wrong scheme, an empty segment, or a partial wildcard token | Correct the registration to use whole-segment `*` or `**` wildcards |
| 6004 | ERR_SUBSCRIPTION_LIMIT | A session attempted to exceed 1,024 total or 128 wildcard worker registrations | Unregister an existing registration before registering another |

#### Acceptance Tests

- single request/response cycle
- streaming response reassembled in order
- request timeout returns error
- multiple workers on same route handle requests
- response with wrong correlation_id rejected with `6052 ERR_CORRELATION_NOT_FOUND`, while the original caller request remains pending until a valid response or timeout
- backpressure error when buffer full

### KV Domain (Durable Key-Value)

Moved to [kv.md](kv.md).

