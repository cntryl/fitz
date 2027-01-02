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
(`FITZ_STREAM_SUBSCRIPTION_BUDGET_MIB`, 128 MiB by default). A rejection can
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

## Stream READ filters

These limits apply to registrations under Wire 3 capability 7.

| Setting | Default | Large workload preset |
| --- | --- | --- |
| `FITZ_STREAM_MAX_READ_FILTERS_PER_SESSION` | 256 | 1,024 |
| `FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB` | `16` | `256` |
| `FITZ_STREAM_READ_FILTER_BUDGET_MIB` | `64` | `768` |

Capacity is charged as encoded bytes, owned residual string bytes, 96 bytes
per term, and 5,120 bytes per registration for indexes and a selector cache.
Each filter is capped at 256 KiB encoded and 8,192 total clauses and
`AnyOf` operands combined. Explicit release and disconnect return capacity.
The large preset budgets for three sessions with 857 distinct 1,670-clause
filters each at 64 bytes per exclusion. Provision memory for this budget
alongside storage, transport, and subscriptions.

`fitz_stream_read_filters` and `fitz_stream_read_filter_charged_bytes` expose
current broker-wide use. For a dashboard in MiB, use
`fitz_stream_read_filter_charged_bytes / 1048576`. The counters prefixed
`fitz_stream_read_filter_` track registrations, reuse, limit rejections, and
invalid references.

To measure cold registration, warm reference reads, and legacy READ with the
larger preset, run the release TCP benchmark:

```bash
FITZ_STREAM_MAX_READ_FILTERS_PER_SESSION=1024 \
FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB=256 \
FITZ_STREAM_READ_FILTER_BUDGET_MIB=768 \
cargo bench -p fitz-e2e --bench stream_read_filters
```

The benchmark reports request bytes, charged registration bytes, throughput,
and p50 and p99 latency. Pass `-- --legacy` to run only the unfiltered and small
inline-filter workloads. Run the matcher comparison separately with
`cargo test --release -p fitz-stream --features benchkit should_accelerate_large_exact_exclusion_sets -- --ignored --nocapture`.

## Connection multiplexing

TCP and WebSocket use the same fixed windows. All transport byte limits still
apply. No additional configuration is required.

| Work | Limit | Scope |
| --- | ---: | --- |
| Requests awaiting terminal responses | 64 | Connection |
| RPC worker responses and cleanup acknowledgements | 64 | Connection |
| Unacknowledged Notice publishes | 64 | Connection |
| Waiting admission turns | 256 | Route family per domain with receipts |
| Outstanding Stream deliveries including deferred work | 256 | Route family |
| Outstanding ordinary RPC or Notice deliveries | 256 | Route family per domain |
| Queue deliveries | 1–64, adaptive | Route family |
| Active Stream storage groups | 1 | Route family |
| Stream storage workers | Stream shard count | Broker |

RPC completions have a separate family allowance of 64 and a five-second
admission deadline. Expiry closes the worker session. An UNREGISTER waits until
the results that its session sent earlier are admitted. A Notice publish without
an acknowledgement request waits for a free place while its family makes
progress. When none becomes free for one second, that publish and the ones behind
it are dropped and counted in
`fitz_transport_dropped_messages_total{domain="notice"}` until there is a place
again. The session stays open. The broker stops reading from a connection while
256 of its frames wait for admission or a receipt. A registered Stream
filter remains charged after RELEASE until its last deferred read completes or
the session closes. A storage group can contain at most 64 distinct Sync
resources and remains subject to the Stream batch byte limit.

## Open KV transactions

The connection limit of 64 requests in flight counts a BEGIN until the
broker answers it. The transaction can stay open after that. KV has no
separate count limit per session for open transactions. A session can keep
several readers on one resource and one writer on each of several resources.
Each open transaction holds a snapshot. It can keep old versions of rows
in storage. Commit or roll back transactions promptly.

Every 250 milliseconds, each family checks for transactions that have reached
the [idle limit](../user-guides/vars.md). One pass rolls back at most 256
idle transactions in that family, across all its sessions. For example,
1,025 idle readers take five passes if only the periodic sweep ends them.
The last readers can keep their snapshots for more than a second after
the idle limit. A disconnect releases all the session's open transactions
during cleanup.

## Open KV commits

Storage works on at most 1,024 unanswered KV commits for the whole broker and
refuses more. Each route family may use an equal share of 896 of them, and at
least one. The other 128 are for DROP, restores and inventory estimates. With
one family the share is 896, with two it is 448, and with 256 it is 3.

Further COMMITs wait in their family, in the order of arrival. One that gets no
place within 30 seconds answers `1057`, and nothing of it is applied. A COMMIT
of a read-only transaction needs no place.

The share limits how many `Sync` commits one family can have on their way to the
cloud provider at the same time. With hundreds of families, put independent
writes into fewer transactions. Above 896 families the shares together exceed
the limit of storage, so a COMMIT can answer `1057` at once when nearly all of
them commit at the same time.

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
memory earlier, so many names do not fill the memory. The next message of such
a queue reads it from storage again. Until then, the admin pages do not list
it. Repeated COMPLETE and NACK requests still get the same answer.

Applications should still use a fixed set of queue names, not one for each job
or user. The number of names is not limited, but storage keeps a counter and an
index row for every name that ever had a message, and nothing removes them. They
take `2 x (realm + area + resource) + 56` bytes for each name, without the
overhead of the storage (calculated): about 14 MB for 100,000 names of 40 bytes.
The broker reads all of them before it is ready, so each start takes longer.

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

## Lease State Limits

Lease ownership keys are limited to 50,000 across the broker, and pending
acquires are limited to 100,000 across the broker. Both limits are shared by
all RouteFamilies; the existing limit of 100 pending acquires on one lease
still applies. The broker returns `BUSY` (`5005`) without applying an acquire
that would exceed either aggregate limit. Back off and retry. Release, expiry,
and disconnect return a held-key slot when no waiter takes over. Disconnect and
waiter timeout return a pending-acquire slot.

## Memory for Single Delivery

Each single-delivery schedule keeps the turns of its matching subscriptions
from the last fire. The list takes 16 bytes per match. At the next fire, the
schedule rebuilds the list and keeps at most 64 places for subscribers who
left, at 8 bytes each. When no subscription matches the route, the broker
drops its turn history.

One session can match a route with one exact subscription and up to 128
wildcards. This bounds the entries in one schedule's turn history to
`129 × FITZ_MAX_CONNECTIONS` matches plus 64 vacant places. With the default
10,000 connections, that is at most 20,640,512 bytes of entries per schedule.
Allow extra memory for the route, the cursor, allocation overhead and the
temporary lists used during delivery. There is no shared budget for all
schedules. The examples below count only the matching subscriptions.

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
socket. The configured wire message limit (_m_ in the table, set by
`FITZ_MAX_MESSAGE_KIB`) raises the limits when it is above 4 MiB.

| Who holds the frames | Limit | With a larger _m_ |
| --- | --- | --- |
| Each direction of a session, always free | 8 KiB | 8 KiB |
| Each direction of a session, at most | 8 MiB | 2 _m_, if that is more |
| A worker connection that gets another RPC call, with all it has not read | 4 MiB | _m_, if that is more |
| All connections that have not authenticated yet | 32 MiB | _m_, if that is more |
| All sessions of one route family | 72 MiB | the limit of a direction, plus 64 MiB or, if that is more, 2 _m_ |
| The broker | 144 MiB | twice the limit of a family |
| The broker, with RPC responses and cancellations from clients | 180 MiB, half of it for one family | two and a half times the limit of a family |
| The broker, with replies | 216 MiB, half of it for one family | three times the limit of a family |
| Extra space for forwarded RPC responses | 72 MiB, half of it for one family | the limit of a family |

A session takes room only while it holds less than its family has free, and a
family only while it holds less than the broker has free. One busy family can
therefore fill its 72 MiB and leaves as much for the others, and one busy session
leaves room for its neighbours. The waiting Notice publishes below follow the same
rule. The first 8 KiB of each direction do not count in the shared limits, so
CONNECT, small requests and their answers pass while everything else is full.

Replies, RPC responses and cancellations cannot be refused without losing an
outcome. The limit of the family does not apply to them, only the limit of their
session and the shared limits for results and replies, by the same rule: one family can hold
108 MiB with them, and two families 72 MiB each. The broker's own messages
about cancellations (305), to workers and to callers, count only for their session.
They have a few bytes each, so its 1,000 message slots bound them.

An authenticated worker's RPC response (303) reserves room for its incoming frame
and a copy for the caller. The copy uses the separate forwarding allowance. It
stays reserved until the caller's transport releases the reply or the broker drops
the result. Other replies cannot use this space. A worker waits before admission if
either allowance is full. The caller's own limit on outgoing frames still applies.

An RPC call for a worker can wait in the RPC domain instead. It finds no room when
the worker's connection holds as much as its family has free, when it would hold more
than half of its 8 MiB with the call, or when half of its message slots are in use.
All messages that the worker has not read count for this, not only calls. The other
half stays free for replies and cancellations. Such a call goes to another worker or
waits if the family has room. `fitz_rpc_worker_queue_full_total` counts each time a
worker had no room.

**Waiting RPC calls share 64 MiB per route family** in addition to the transport
limits above. Each call counts the bytes of its body, route and trace context.
The broker also limits waiting calls to 1,000 per route and live calls to 4,096
across the broker. The byte limit excludes bookkeeping and calls already sent to
workers. Dispatch, cancellation, timeout and caller disconnect free the bytes.
A call that needs to wait and would exceed the limit gets BUSY (6005). A call
that can go straight to a worker needs no waiting space.

A frame is accepted as a whole, so each shared limit can be exceeded by one
message. **With 1,000 connections and the default message limit, waiting frames
use at most 306 MiB**. This includes 216 MiB for shared frames, 72 MiB for
forwarding, one extra message of 1 MiB for each allowance and 8 KiB for each
direction of each connection (16 MiB). Reaching this bound needs clients of
several families that stop reading while they have many requests in progress.

The buffers of each connection come on top. The read buffer has the part of a
message that has arrived so far. The write buffer has a copy of the frames that
are being written, up to one message and 64 KiB, and keeps its largest size until
the connection ends. If all of the 1,000 connections send and receive messages of
1 MiB, their buffers use about 2 GiB more. Only `FITZ_MAX_CONNECTIONS` and
`FITZ_MAX_MESSAGE_KIB` limit them.

Connections that never authenticate can hold 33 MiB of frames plus 8 KiB each,
whatever they send, and `FITZ_MAX_PENDING_CONNECTS` limits their number.

When a limit is reached:

- A request answers BUSY/NOT_APPLIED, and the session stays open. The refusal is a
  reply and needs no room in the limit that refused the request. Two families that
  are full of unread replies are enough to cause this for requests of over 8 KiB in
  the other families.
- A session that has more than 8 KiB of unread replies or notifications gets BUSY
  for new requests while its family or the broker is full. It can continue as soon
  as it reads. Cancelling a call always remains possible.
- A Notice publish that did not ask for an acknowledgement is dropped and counted
  in `fitz_transport_dropped_messages_total{domain="notice"}`. While its session
  is open, every publish reaches Notice, counts there, or is answered with BUSY.
- A live notification is dropped for that subscriber.
- An RPC response or a cancellation from a client waits up to 5 seconds for room.
  The broker reads nothing else from that connection meanwhile. This is only for the
  limits in bytes, not for the 1,000 message slots of the connection.
- A session closes when a reply finds no room, or an RPC response or a cancellation
  still finds none, which leaves its outstanding outcomes indeterminate. This happens
  to a session that holds 8 MiB itself, and to sessions of a family that holds its
  whole part of the 216 MiB. A worker can also time out waiting for the forwarding
  allowance. A session closes when a frame finds no room before
  HELLO was sent.

**Clients that stop reading can get healthy sessions of their own family closed.**
While they hold the whole part of the family, any other session of it closes when
its next ordinary reply does not fit into the 8 KiB that are always free,
together with what it has not read yet. A session that reads at once is closed too
if that message alone is larger. This ends when the clients read again, or when the
broker closes their connections after 60 seconds, as the next section describes. A
client that keeps taking a little is not closed and can hold its part for as long.

One such family does the same to another one only if that holds 54 MiB or more
itself. A family that holds next to nothing is safe until about eight others are
full at once, or about five with messages of 16 MiB.

### Clients that take nothing

The broker closes a TCP or WebSocket connection when messages wait to be written
and the client has taken no byte of them for 60 seconds. This also ends clients
whose process is frozen and clients whose machine is gone. Their subscriptions,
worker registrations, transactions and unread messages go with the session.

- **A slow client stays connected** as long as it takes something. The broker asks
  the kernel how many bytes the client's machine has acknowledged. That count stops
  when the receive buffer of the client is full, and only rises again when the
  client has emptied a part of it, about a sixteenth or somewhat more. With a buffer
  of 8 MiB, a client therefore has to read up to about 750 KiB a minute. A client
  that reads less can be closed although it never stops reading, but only once the
  buffers of both machines are full.
- **An idle client is not affected.** The time only runs while a write waits. A
  client that stops reading is therefore not noticed until the buffers of both
  machines are full, typically after some MiB.
- **A pause is allowed over TCP.** A worker that handles one call at a time and does
  not read meanwhile is safe, because no call runs for more than 30 seconds.
- **A WebSocket client also has to answer pings**, within 10 seconds. The broker
  makes an exception while a write waits, and while the client takes messages that
  still wait on the machine of the broker. It cannot see messages that wait unread in
  the client's receive buffer. A client that needs more than 10 seconds to work
  through those is closed, and so is a worker that does not read during a longer
  call. Read the connection apart from the work.
- **Behind a proxy, the proxy is the client.** Its reading counts, and its buffers
  fill before the broker notices anything.
- `fitz_write_timeouts_tcp_total` and `fitz_write_timeouts_websocket_total` count
  the closed connections. The broker also logs a warning for each of them.

The 60 seconds cannot be configured. The broker counts bytes only on Linux. On other
systems a whole write has to finish within that time.

### Other limits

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
