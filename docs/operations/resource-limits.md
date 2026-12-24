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
`fitz_{domain}_registration_threshold_{128,1024,10000}_total` increments once,
the first time the broker-wide high-water mark reaches each value. These
counters only observe; they do not enforce any limit.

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
Unacknowledged Notice publishes may be dropped. Required protocol traffic
that cannot be buffered, and required outgoing replies that cannot be encoded
or queued, close the session, leaving outstanding outcomes indeterminate.
Best-effort live notifications can be dropped. Actors never wait for a slow
consumer to free byte capacity. Stream notifications include a per-canonical-
selector sequence so a later delivery can reveal a gap; a dropped final
notification followed by silence is not signalled immediately. The sequence is
not replay state, and clients reconcile from their own checkpoints. See the
[Stream notification contract](../clients/spec/stream-notifications.md).

A Notice publish that waits for delivery still holds its incoming frame. It
counts against the publisher's session budget and the shared budget until it
has been offered to every subscriber. These two bounds are normally reached
first: 8 MiB of waiting publishes for one session, and 64 MiB for all sessions
together. Further requests of that session, or of every session, are then
refused as described above, including requests for other domains.

Each route family has one more bound, which also counts the lists of
subscribers: while its waiting publishes hold about 64 MiB, a publish is refused
for all its subscribers and counted in `fitz_notice_delivery_drops_total`. The
count leaves out the overhead of memory allocation. With very small messages the
process can use about 1.6 times as much.

These bounds cover transport-owned frame bytes. They are not a process RSS
limit: socket/parser buffers, encoding workspaces, storage, and domain state
have separate allocation and capacity boundaries.
