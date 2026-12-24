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

The number of queues that a wildcard RESERVE matches is not limited.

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

TCP and WebSocket count the frames that wait in the broker: incoming ones until
their domain has taken them, and outgoing ones until they are written to the
socket. `FITZ_MAX_MESSAGE_BYTES` (_m_ in the table) raises the limits when it is
above 4 MiB. Nothing else configures them.

| Who holds the frames | Limit | With a larger _m_ |
| --- | --- | --- |
| Each direction of a session, always free | 8 KiB | 8 KiB |
| Each direction of a session, at most | 8 MiB | 2 _m_, if that is more |
| All connections that have not authenticated yet | 32 MiB | _m_, if that is more |
| All sessions of one route family | 72 MiB | the limit of a direction, plus 64 MiB or, if that is more, 2 _m_ |
| The broker | 144 MiB | twice the limit of a family |
| The broker, with replies and RPC deliveries | 216 MiB | three times the limit of a family |

A session takes room only while it holds less than its family has free, and a
family only while it holds less than the broker has free. One busy family can
therefore fill its 72 MiB and leaves as much for the others, and one busy session
leaves room for its neighbours. The waiting Notice publishes below follow the same
rule. The first 8 KiB of each direction do not count in the shared limits, so
CONNECT, small requests and their answers pass while everything else is full.

A frame is accepted as a whole, so each shared limit can be exceeded by one
message. **With 1,000 connections and the default message limit, waiting frames
use at most 233 MiB**: 216 MiB, one message of 1 MiB, and 8 KiB for each direction
of each connection (16 MiB). This needs many clients that stop reading while they
have calls in progress; without them, the most is 161 MiB. Connections that never
authenticate can hold 33 MiB plus 8 KiB each, and
`FITZ_MAX_PENDING_CONNECTS` limits their number. The part of a message that has
arrived before the rest is in the read buffer of its connection and is not
counted here.

When a limit is reached:

- A request answers BUSY/NOT_APPLIED, and the session stays open. The refusal is a
  reply and needs no room in the limit that refused the request.
- A session that has more than 8 KiB of unread replies or notifications gets BUSY
  for new requests while its family or the broker is full. It can continue as soon
  as it reads. Cancelling a call always remains possible.
- A Notice publish that did not ask for an acknowledgement is dropped and counted
  in `fitz_transport_dropped_messages_total{domain="notice"}`. While its session
  is open, every publish reaches Notice, counts there, or is answered with BUSY.
- A live notification is dropped for that subscriber.
- Replies, RPC deliveries, RPC responses and cancellations cannot be refused
  without losing an outcome. Only the 8 MiB of their own session and the 216 MiB
  can stop them. Then the session closes, which leaves its outstanding outcomes
  indeterminate. So does a frame from a client that has not received HELLO yet.

Message-count and connection limits also apply. Actors never wait for a slow
consumer to free byte capacity. Stream notifications include a
per-canonical-selector sequence so a later delivery can reveal a gap; a dropped
final notification followed by silence is not signalled immediately. The sequence
is not replay state, and clients reconcile from their own checkpoints. See the
[Stream notification contract](../clients/spec/stream-notifications.md).

A Notice publish leaves these limits when its route family accepts or refuses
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
