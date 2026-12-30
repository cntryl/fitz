# Wire 3 Extension Registry

Extension field IDs are scoped by message direction and message ID. An ID is
assigned once, is never reused, and remains reserved after retirement. The
wire entry contains only the field ID, value length, and value; type and
meaning come from this registry.

Field ID zero is reserved. Encoders emit fields in ascending ID order;
decoders accept any order. A known singleton may occur once. Repeatable fields
must be declared as such and preserve their wire order. Unknown fields are
skipped after bounds validation and are not copied or retained.

## Assigned fields

| Direction | Message | Field ID | Name | Value | Presence and default | Repeatable | Capability dependency | Lifecycle |
|---|---|---:|---|---|---|---|---|---|
| Client → broker | CONNECT (1) | 1 | `capability_ids` | `[u16 count][count × u32 capability_id]` | Required; empty list means no client capabilities | No | None | Active |
| Broker → client | HELLO (2) | 1 | `capability_ids` | `[u16 count][count × u32 capability_id]` | Required; empty list means no broker capabilities | No | None | Active |
| Broker → client | HELLO (2) | 2 | `registration_limits` | Exactly 24 bytes: `[u32 BE non_stream_total][u32 BE non_stream_wildcards][u64 BE stream_total][u64 BE stream_shared_budget_bytes]` | Optional; absent means limits are undisclosed | No | None | Active |
| Client → broker | ENQUEUE (200) | 1 | `ttl_hours` | Positive `[u32 BE]`, exactly 4 bytes | Optional; absent uses the configured broker message lifetime | No | 1 | Active |
| Client → broker | ENQUEUE (200) | 2 | `trace_context` | `[string traceparent][string tracestate]`, at most 1,024 bytes | Optional; absent starts a new trace | No | 5 | Active |
| Client → broker | Every other request (not CONNECT, not ENQUEUE) | 1 | `trace_context` | `[string traceparent][string tracestate]`, at most 1,024 bytes | Optional; absent starts a new trace | No | 5 | Active |
| Client → broker | KV COMMIT (101) | 2 | `write_count` | Exactly 8 bytes, `[u64 BE]` | Optional. Omission commits the accepted writes | No | 6 | Active |
| Client → broker | Stream COMMIT (602) | 2 | `write_count` | Exactly 8 bytes, `[u64 BE]` | Optional. Omission commits the accepted events | No | 6 | Active |
| Broker → client | NOTIFY (504) | 1 | `trace_context` | `[string traceparent][string tracestate]`, as the publisher sent it | Present only if the publisher sent it and this session negotiated 5 | No | 5 | Active |
| Broker → client | REQUEST (302) delivered to a worker | 1 | `trace_context` | `[string traceparent][string tracestate]`, as the caller sent it | Present only if the caller sent it and this session negotiated 5 | No | 5 | Active |
| Broker → client | Queue RESERVE (202) response | 1 | `trace_contexts` | `[u32 BE count]`, then `count` × `[u32 BE item_index][trace_context]` | Present only if a returned message has a trace context, there is room for it, and this session negotiated 5 | No | 5 | Active |
| Broker → client | Stream READ (604) and READ_WITH_FILTER (613) responses | 1 | `trace_contexts` | `[u32 BE count]`, then `count` × `[u32 BE item_index][trace_context]` | Present only if a returned event has a trace context, there is room for it, and this session negotiated 5 | No | 5 | Active |
| Broker → client | Stream NOTIFY (609) | 1 | `trace_context` | `[string traceparent][string tracestate]`, as sent with the first APPEND of the commit that has one | Present only if an APPEND of the commit had one and this session negotiated 5 | No | 5 | Active |

Capability IDs are nonzero and strictly ascending within the field. The active
set is the intersection of both peers' advertised sets. Unknown capability
IDs are ignored. The broker advertises IDs `1` through `7`. The legacy `client_caps` and `broker_caps` fields in
the handshake core remain zero and are not aliases for these lists.

## Assigned capabilities

| ID | Name | Required behavior |
|---:|---|---|
| 1 | `queue_message_ttl` | ENQUEUE may specify a positive TTL override in hours through field 1. Clients must fail clearly if requested TTL semantics cannot be negotiated. |
| 2 | `queue_nack` | Client may send NACK (210) to relinquish a current reservation with a visibility delay in seconds. |
| 3 | `kv_get_batch` | Client may send GET_BATCH (113), which reads a bounded batch from one family snapshot. |
| 4 | `stream_gap_sequence` | Stream NOTIFY JSON includes additive `seq`; when negotiated, successful SUBSCRIBE (607) appends the selector's next sequence as a trailing u64. |
| 5 | `trace_context` | Active only when both peers advertise it. Requests may carry the caller's W3C trace context, and Notice, RPC, Queue and Stream deliveries carry it to sessions that negotiated it. |
| 6 | `commit_write_count` | A COMMIT carrying `write_count` requires exactly that many accepted writes. |
| 7 | `stream_read_filter_ref` | A client may register, release, and use ephemeral Stream READ filters through messages 611–613. |

`registration_limits` has no capability dependency. Its components report the
configured per-session total for each non-Stream domain (KV, Queue, RPC,
Lease, Notice, and Schedule), the configured wildcard subset for each of those
domains, the Stream total per session, and the configured broker-wide shared
Stream registration byte budget, respectively. This is capacity information,
not the current live count, remaining capacity, or a guarantee that a new
registration will be admitted. Older clients skip the optional field; if it is
absent, the limits are undisclosed.

The default value is `[1024, 128, 10000, 134217728]`.

TTL does not add fields to the ENQUEUE core or RESERVE response core. A
message without a TTL override needs no extension envelope. Broker defaults
apply independently of negotiated capabilities. Behavior tests live in
`tests/queue_delivery_controls.rs`, the Queue actor retention/NACK tests, and
the Wire 3 extension and session capability tests. Shared byte vectors are
in `tests/fixtures/golden/wire3_vectors.txt`.

## `commit_write_count`

A client that requires the count check MUST advertise capability 6 in CONNECT
and confirm it in HELLO before sending a counted COMMIT. An older broker skips
unknown fields and could commit a partial batch. A broker that recognizes the
field rejects its use without negotiation with protocol error `0010` (UNSUPPORTED).
If the transport buffer is full, it can refuse a well-formed frame with `0005`
(BUSY) before it checks the negotiated capabilities. A repeated field or a
value of any length other than eight bytes is malformed and closes the
connection before dispatch.

Field 2 can accompany trace context in field 1. It counts the intended writes
in this transaction or append session. A refused write still counts toward
that total. Count a retry of the same refused write only once.
The broker compares it with the number of successful [KV writes](kv.md#commit-after-a-refused-write)
or [Stream appends](stream.md#commit-request) before submitting the batch.
A mismatch applies nothing and leaves the transaction or session open.
The count checks quantity only. Clients still need to check each write response.

## `trace_context`

The value is two Wire 3 strings, `[u32 BE length][UTF-8 bytes]` each:
`traceparent`, then `tracestate`. `tracestate` may be empty. Both follow
[W3C Trace Context](https://www.w3.org/TR/trace-context/).

The field never affects whether a request succeeds. A value that is over 1,024
bytes in total, does not decode exactly, or holds an invalid `traceparent` is
ignored, and the broker's span starts a new trace. A repeated field is ignored
in the same way, which is an exception to the singleton rule above. A session
that did not negotiate capability 5 has the field ignored.

The broker passes the value of a valid field to Notice subscribers and RPC
workers unaltered. It omits the field when adding it would exceed the message
size limit.

### Stored trace contexts

The broker stores the value of an ENQUEUE with the message, and that of a Stream
APPEND with the event. RESERVE and READ return the stored values in one
`trace_contexts` field:

```text
[u32 BE]  count
repeat count times:
  [u32 BE]  item_index       position in the answer's list, from 0
  [string]  traceparent
  [string]  tracestate
```

Indexes ascend. For RESERVE they count the leases, and for READ all page items,
filtered ones included. An item that is not listed has no trace context, or none
that fits. Stream NOTIFY announces a whole commit, so it carries only one value:
that of the first event in the commit that has one. READ returns the value of
each event. Stream LAST, Queue NOTIFY and domain snapshots carry none.

A stored value stays with its message or event. It is the same after a
redelivery, a delay, a restart, and a replay from the dead-letter queue, and is
deleted with the message or event. ENQUEUE does not detect repeated requests:
each one creates a message with the value that came with it.

Messages and events always come first:

- RESERVE and READ select items as if no trace context existed. The field uses
  the room that remains under `max_message_bytes`, and for READ under the
  request's `max_bytes`. It lists values in item order and stops at the first
  that does not fit. A READ whose `max_bytes` is filled by events returns none;
  a client that needs them asks for a larger `max_bytes`.
- A stored value counts towards the 400 KiB size of a Stream event and towards
  the append batch byte limit. If it does not fit, the event is stored without
  it. When a later event needs the room in the batch, the newest values are left
  out first.
- In cloud mode, storage refuses a transaction above a sixteenth of its memory
  budget. The broker then stores the message of an ENQUEUE, or the events of a
  COMMIT, without their values, if storage accepts that. The NOTIFY of such a
  COMMIT can still carry its first value, although a later READ returns none.
- A Queue message is stored without the value if no RESERVE could return both.
- All families share the room for waiting Stream notifications. When it is full, a
  new NOTIFY and the waiting ones of the same route family lose their values before
  the new one is dropped. The values of other families stay.

**Consumers link, they do not join.** A message or event can be handled long
after it was sent, more than once, and by several consumers. Start a new trace
for the processing span and add a span
[link](https://opentelemetry.io/docs/concepts/signals/traces/#span-links) to the
stored context. Do not use it as the parent. With COMPLETE and other requests of
the consumer, send the consumer's own trace context. A live Notice or RPC
delivery belongs to the request behind it, so there the value can be the parent.
The broker follows the same rule: its spans for RESERVE and READ are never
children of a stored trace context.

The golden vectors use
`traceparent = 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01` and an
empty `tracestate`. The field value is:

```text
00000037 30302d34626639326633353737623334646136613363653932396430653065343733362d303066303637616130626139303262372d3031 00000000
```

`kv_begin_wire3_trace_context_corr1`,
`enqueue_wire3_ttl2h_trace_context_corr1`,
`notice_notify_wire3_trace_context_sub7`,
`queue_reserve_response_wire3_trace_contexts_corr4`,
`stream_read_response_wire3_trace_contexts_corr5`, and
`stream_notify_wire3_trace_context_sub7` in
`tests/fixtures/golden/wire3_vectors.txt` hold complete frames. Behavior tests
live in `tests/otel_operation_spans.rs` and in the trace context tests of the
Queue and Stream crates.

## Future assignments

Every proposal must record direction, message ID, field ID, wire type, presence
and default behavior, repeatability, size limit, semantic meaning, capability
dependency, and lifecycle. It must also identify the behavior tests and shared
golden vectors that cover it. Changes to storage formats or stored-data
migrations are reviewed independently from this registry.
