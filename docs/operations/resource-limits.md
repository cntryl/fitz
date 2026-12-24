# Resource Limits

Fitz bounds live registrations and transport-owned frame bytes. Other limits
are documented with their owning domain or configuration setting.

## Live Registration Limits

Limits apply per session. Each session has its own allowance, and
disconnecting releases it. Duplicate registrations are idempotent and are
checked before any limit is charged.

| Domain | Registrations per session | Wildcard subset | Over the limit |
|---|---|---|---|
| KV, Notice, Queue, Lease, RPC, Schedule | 1,024 | at most 128 | `1004`, `3004`, `4004`, `5004`, `6004`, `7004` |
| Stream | 10,000 by default (`FITZ_STREAM_MAX_SUBSCRIPTIONS_PER_SESSION`) | no separate cap | `2004` |

Stream registrations are also charged against a broker-wide byte budget
(`FITZ_STREAM_SUBSCRIPTION_BUDGET_BYTES`, 128 MiB by default). A rejection can
come from either the per-session limit or the shared budget. See the
[operator guide](operator-guide.md#stream-subscription-capacity) for the
charge per registration.

### Registration telemetry

`fitz_{domain}_registrations` and `fitz_{domain}_registrations_high_water`
report broker-wide totals for each domain. They are not per-session values.
The registrations of a route family that failed closed no longer count.
`fitz_{domain}_registration_threshold_{128,1024,10000}_total` increments once,
the first time the broker-wide high-water mark reaches each value. These
counters only observe; they do not enforce any limit.

## Queue Limits

| Limit | Value | Over the limit |
|---|---|---|
| Waiting RESERVE requests per route family | 128 | `4005` |
| Waiting RESERVE requests per session | 16 | `4005` |
| Remembered COMPLETE and NACK answers per route family | 65,536, for five minutes | The oldest are forgotten |
| Queues without a message in memory per route family | 16,384 | Those that were not used for the longest time leave memory |

The number of queues that a wildcard RESERVE matches is not limited.

A queue stays in memory while it is in use and for at least five minutes after
that. Without a message it takes 2 to 5 KB, plus 16 bytes for each message of
its last busy minute. Beyond the limit above, queues without a message leave
memory earlier, so clients can use a new name for each job. The next message of
such a queue reads it from storage again. Until then, the admin pages do not
list it. Repeated COMPLETE and NACK requests still get the same answer.

The number of queues with a message in memory is not limited, so clients that
leave messages in many names need memory for all of them: about 2 KB for each
name, plus its messages.

A RESERVE, COMPLETE, NACK, or EXTEND on a name without messages keeps no queue
in memory. If a RESERVE waits for one, it counts against the limits above.

After a failed attempt to read queues, a family pauses for one to ten seconds
before the next one. When storage works again, it therefore starts to read these
queues after ten seconds at most, however many there are, and reads them one
after the other without further pauses. Each queue that is itself damaged can
add one pause.

## Memory for Single Delivery

A schedule with single delivery remembers the turns of its matching
subscriptions, so that each of them gets its turn. This takes about 16 bytes for
each matching subscription, in every such schedule that fires, until its
subscribers leave. No limit applies to it.

| Schedules with single delivery | Matching subscriptions | Memory |
| --- | --- | --- |
| 10,000 | 100 | about 16 MB |
| 100,000 | 100 | about 160 MB |
| 100,000 | 1,000 | about 1.6 GB |

If you need very many of both, use narrower subscription patterns, so that each
schedule matches fewer subscriptions.

## Transport byte admission

TCP and WebSocket share one frame-byte budget across their listeners. Each
session shares a second budget between incoming frames and outgoing replies
and notifications. Defaults are 64 MiB shared and 8 MiB per session. Each
budget is raised to at least twice `max_message_bytes` when a larger message
limit is configured. Message-count and connection limits also apply.

Admission occurs before queueing a complete frame. A reservation remains held
through processing and transport writes, including retained `Bytes` clones
and slices. Releasing the final owner returns the capacity. Failed shared
admission returns any provisional session reservation immediately.

An incoming response-bearing request refused before dispatch receives
BUSY/NOT_APPLIED when its session is established and the refusal can be queued.
The refusal needs room in the same budgets. When a request that is smaller than
its refusal finds no room, the refusal usually finds none either, and the session
closes. Unacknowledged Notice publishes may be dropped, which no metric counts.
Required protocol traffic that cannot be buffered, and required outgoing replies
that cannot be encoded or queued, close the session, leaving outstanding outcomes
indeterminate. Best-effort live notifications can be dropped. Actors never wait
for a slow consumer to free byte capacity. Stream notifications include a
per-canonical-selector sequence so a later delivery can reveal a gap; a dropped
final notification followed by silence is not signalled immediately. The sequence
is not replay state, and clients reconcile from their own checkpoints. See the
[Stream notification contract](../clients/spec/stream-notifications.md).

A Notice publish leaves these budgets when its route family accepts or refuses
it, because the broker copies the message of an accepted one out of the incoming
frame. Publishes that wait for delivery to slow subscribers therefore cost
notices, not connections. A publish that its family has not looked at yet still
counts, like any other request.

The waiting publishes have a bound of their own, which also counts their lists
of subscribers. The whole broker has 128 MiB for them, and each route family may
hold as much as is still free. A single busy family can therefore use 64 MiB, and
a quiet one still has room for a burst of 32 MiB beside it. Families that are busy
for long get equal parts: 43 MiB each with two of them, and 2 MiB with 64. When
many families send large bursts at the same moment, the last ones get less until
the first ones have delivered some of theirs.

A family that holds less than 64 KiB can always publish, so a burst of small
publishes gets through even when the others hold everything. Any other publish is
refused when its family holds as much as is free. It is then refused for all its
subscribers, adds one to `fitz_notice_delivery_drops_total` for each of them, and
answers BUSY (3005) if it asked for an acknowledgement.

The most that all families hold is therefore 128 MiB plus, for each family, 64 KiB
and two publishes: one that goes over the limit, and one that is being delivered.
One publish holds its message and up to 16 bytes for each subscriber. The bound
leaves out the overhead of memory allocation: with very small messages the process
can use about 1.7 times as much.

These bounds cover transport-owned frame bytes and waiting Notice publishes. They
are not a process RSS limit: socket/parser buffers, encoding workspaces, storage,
and domain state have separate allocation and capacity boundaries.
