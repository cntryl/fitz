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
| Client → broker | ENQUEUE (200) | 1 | `ttl_hours` | Positive `[u32 BE]`, exactly 4 bytes | Optional; absent uses `FITZ_QUEUE_MESSAGE_TTL` | No | 1 | Active |
| Client → broker | ENQUEUE (200) | 2 | `trace_context` | `[string traceparent][string tracestate]`, at most 1,024 bytes | Optional; absent starts a new trace | No | 5 | Active |
| Client → broker | Every other request (not CONNECT, not ENQUEUE) | 1 | `trace_context` | `[string traceparent][string tracestate]`, at most 1,024 bytes | Optional; absent starts a new trace | No | 5 | Active |
| Broker → client | NOTIFY (504) | 1 | `trace_context` | `[string traceparent][string tracestate]`, as the publisher sent it | Present only if the publisher sent it and this session negotiated 5 | No | 5 | Active |
| Broker → client | REQUEST (302) delivered to a worker | 1 | `trace_context` | `[string traceparent][string tracestate]`, as the caller sent it | Present only if the caller sent it and this session negotiated 5 | No | 5 | Active |

Capability IDs are nonzero and strictly ascending within the field. The active
set is the intersection of both peers' advertised sets. Unknown capability
IDs are ignored. The broker advertises IDs `1`, `2`, `3`, `4`, and `5`. The legacy `client_caps` and `broker_caps` fields in
the handshake core remain zero and are not aliases for these lists.

## Assigned capabilities

| ID | Name | Required behavior |
|---:|---|---|
| 1 | `queue_message_ttl` | ENQUEUE may specify a positive TTL override in hours through field 1. Clients must fail clearly if requested TTL semantics cannot be negotiated. |
| 2 | `queue_nack` | Client may send NACK (210) to relinquish a current reservation with a visibility delay in seconds. |
| 3 | `kv_get_batch` | Client may send GET_BATCH (113), which reads a bounded batch from one family snapshot. |
| 4 | `stream_gap_sequence` | Stream NOTIFY JSON includes additive `seq`; when negotiated, successful SUBSCRIBE (607) appends the selector's next sequence as a trailing u64. |
| 5 | `trace_context` | Active only when both peers advertise it. Requests may carry the caller's W3C trace context, and live Notice and RPC deliveries carry it to sessions that negotiated it. |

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
size limit. It is not stored with Queue messages or Stream events, so Queue
RESERVE and Stream READ and NOTIFY do not return it.

The golden vectors use
`traceparent = 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01` and an
empty `tracestate`. The field value is:

```text
00000037 30302d34626639326633353737623334646136613363653932396430653065343733362d303066303637616130626139303262372d3031 00000000
```

`kv_begin_wire3_trace_context_corr1`,
`enqueue_wire3_ttl2h_trace_context_corr1`, and
`notice_notify_wire3_trace_context_sub7` in
`tests/fixtures/golden/wire3_vectors.txt` hold complete frames. Behavior tests
live in `tests/otel_operation_spans.rs`.

## Future assignments

Every proposal must record direction, message ID, field ID, wire type, presence
and default behavior, repeatability, size limit, semantic meaning, capability
dependency, and lifecycle. It must also identify the behavior tests and shared
golden vectors that cover it. Changes to storage formats or stored-data
migrations are reviewed independently from this registry.
