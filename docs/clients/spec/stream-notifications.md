# Stream Notification Sequences

This page defines additive gap hints for Stream `NOTIFY` (609) and its
capability-negotiated `SUBSCRIBE` (607) acknowledgment. The full Stream wire
contract, including the stable section anchors, is in
[stream.md](stream.md#stream-subscribe-607).

## Sequence field

The binary `NOTIFY` frame is unchanged:

```
[u64 BE]  subscription_id
[string]  concrete route
[bytes]   JSON payload
```

Every commit notification JSON payload includes an additive `"seq": <u64>`
field. Older clients may ignore this unknown JSON property. `seq` increases
for each commit matched to a canonical selector. Registrations that resolve to
the same canonical selector share its sequence counter; different canonical
selectors have independent counters.

A matched commit consumes its selector sequence when the notification is
enqueued, including when enqueue is refused or a later delivery to one
subscriber fails. A subscriber that misses a frame can therefore see a jump;
other subscribers to the same selector can still see a contiguous sequence.
Sequence gaps are hints of possible loss, not a durable delivery ledger.

## Trace context

A session that negotiated capability `5` gets the `trace_context` extension
field if an APPEND of the commit had one. A notification announces a whole
commit, so it carries the value of the first such event. READ returns the value
of each event. See
[stored trace contexts](extension-registry.md#stored-trace-contexts).

## SUBSCRIBE acknowledgment

The request stays `[u32 BE pattern_len][bytes pattern]`. The successful
response is
`[u8 status=0][u8 has_subscription_id=1][u64 BE subscription_id][u32 BE data_len=0]`
for clients that have not negotiated capability 4. When `stream_gap_sequence`
(capability ID 4) is negotiated, the broker appends `[u64 BE next_seq]`:

```
[u8]      0                    status: success
[u8]      1                    subscription ID present
[u64 BE]  subscription_id
[u32 BE]  0                    data_len: no response data
[u64 BE]  next_seq             present only with capability 4
```

For a new registration, `next_seq` is the sequence next assigned to its
canonical selector when the registration is created. The first matching
notification delivered to it has `seq >= next_seq`. An idempotent duplicate
SUBSCRIBE reuses that registration's original `next_seq`, even if notifications
are still queued; it does not move the caller's acknowledged baseline. The new
field is trailing and capability gated so the preexisting acknowledgment
remains byte-for-byte unchanged for clients that do not negotiate capability
4.

## Client recovery and limits

When a client observes a discontinuity, it should re-read durable Stream
history from its own checkpoint through the current head, then continue
following notifications. Fitz does not store consumer checkpoints or recover
subscriptions. Re-registering after reconnect creates a fresh registration;
`next_seq` describes the selector's current sequence and does not establish
continuity with the old session.

A gap becomes visible only if a later notification for the same canonical
selector arrives. If the last attempted notification is dropped and the
selector then goes quiet, the client receives no immediate signal. Clients
still need an occasional safety sweep; the sequence field removes the need for
periodic polling as their only gap-detection mechanism, but does not eliminate
all reconciliation.

## Selector validation

Selector syntax and operation support are distinct. `stream://*/orders/created`
is a valid selector for READ and SUBSCRIBE, but unsupported by GET_METADATA;
GET_METADATA returns `2002 INVALID_ROUTE` for that well-formed selector.
Malformed syntax includes empty segments, partial-segment wildcards such as
`ord*ers`, and disallowed `**` placement. SUBSCRIBE and UNSUBSCRIBE return
`2003 INVALID_PATTERN` for a malformed selector and leave the session open.
See the
[Stream selector contract](../../development/routing-design.md#8-stream-selector-contract).
