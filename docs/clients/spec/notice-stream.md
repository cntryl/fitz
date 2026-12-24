### Notice Domain (Fire-and-Forget Live Fanout)

**Purpose:** Ephemeral session-scoped notifications with wildcard pattern matching.

#### Message Types

| Type | Name            | Direction                  |
| ---: | --------------- | -------------------------- |
|  500 | PUBLISH         | Client → Server            |
|  501 | SUBSCRIBE       | Client → Server            |
|  502 | UNSUBSCRIBE     | Client → Server            |
|  503 | UNSUBSCRIBE_ALL | Client → Server            |
|  504 | NOTIFY          | Server → Client (delivery) |

#### PUBLISH Request

```
[u32 BE]  route_len
[bytes]   route (UTF-8, e.g., "notice://realm/area/events")
[u32 BE]  payload_len
[bytes]   payload
```

**No success frame by default.** PUBLISH is fire-and-forget. An accepted PUBLISH fans out to matching subscribers and produces no response. The client MUST NOT wait for a response after sending PUBLISH unless it set `ACK_REQUESTED`.

**`ACK_REQUESTED` (header flag bit 0).** A PUBLISH sent with the flag is answered on message type 500 with the common envelope and the request's correlation. Success (`[u8 0]`) means the broker accepted the publish for fan-out; it never means a subscriber received it, and a publish with no matching subscriber is still acknowledged. When too many notifications already wait for delivery, the broker refuses the publish for all subscribers and answers 3005 `BUSY`. No subscriber gets a refused publish, so sending it again after a backoff does not duplicate it. A publish that some subscribers miss, for example because they read too slowly, is still a success, and so is one that all of them miss for such a reason. A rejected publish answers the same error envelope as below. The flag costs one actor round trip per publish, so clients SHOULD leave it clear on hot paths and set it where a publisher needs to observe drops.

A PUBLISH the broker rejects before fan-out is answered with a PUBLISH (500) error frame that uses the coded error envelope:

```
Response (status=1):
  [u8]     1                    // status: error
  [u16 BE] code           // 3002 invalid route, 3008 bad request, 3005 busy, 3001 unauthorized
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

**Size limit.** A NOTIFY carries the whole PUBLISH value plus an 8-byte `subscription_id`. A PUBLISH whose header, route, and payload come within 8 bytes of `max_message_bytes` could never be delivered, so the broker rejects it with 3008 `BAD_REQUEST`, whether or not it asked for an ACK.

A PUBLISH payload that cannot be decoded also answers 3008. On a broker that requires authentication it closes the connection instead. Because an accepted PUBLISH has no reply, a 500 error frame cannot be matched to its PUBLISH by position. Clients MUST treat it as an asynchronous rejection, not as the answer to a later request.

**Design Notes:**

- No delivery confirmation (best-effort)
- No error for missing subscribers; a PUBLISH with no match is still accepted
- Transport errors (connection closed, frame too large) remain transport-level
- This matches the Notice domain's non-durable, best-effort semantics

#### SUBSCRIBE Request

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

**Idempotency:**
- If client re-subscribes to same pattern, server returns the SAME `subscription_id`
- No duplicate server-side subscription created
- Client is responsible for local multiplexing (tracking multiple handlers per subscription_id)

**Design Notes:**

- Server tracks subscriptions by `(session_id, route_pattern)` tuple
- `session_id` is implicit from connection (not sent by client)
- Duplicate SUBSCRIBE to same pattern is idempotent (returns same `subscription_id`)
- Client handles local multiplexing (multiple handlers per `subscription_id`)
- The permission to read is checked when the server handles SUBSCRIBE. When the session's token expires later, the subscription stays: waiting and new messages are delivered until the session disconnects

#### UNSUBSCRIBE Request

```
[u64 BE]  subscription_id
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

- Client sends `subscription_id` returned from SUBSCRIBE
- Idempotent: unsubscribing non-existent subscription_id returns success
- Server removes subscription for calling session. Messages that still wait for delivery in the broker are discarded, also when the client subscribes to the same pattern again. Messages that were already queued for the connection can arrive after the response, so clients MUST ignore a NOTIFY for a `subscription_id` that they gave up

#### UNSUBSCRIBE_ALL Request

```
(no payload - session_id implicit from connection)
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

- Removes all subscriptions for calling session, and discards waiting messages as UNSUBSCRIBE does
- Idempotent: safe to call even if no subscriptions exist

#### NOTIFY (Server Delivery)

```
[u64 BE]  subscription_id
[u32 BE]  route_len
[bytes]   route (exact published route, not subscription pattern)
[u32 BE]  payload_len
[bytes]   payload
```

**Design Notes:**

- `subscription_id` tells client which subscription(s) matched
- Client demultiplexes to local handlers registered for that `subscription_id`
- Single NOTIFY delivered per `(session_id, pattern)` tuple (server deduplicates)
- If client has multiple handlers for same pattern, client calls all handlers locally

**Example Flow (Client-Side Routing):**

1. Client subscribes: `"notice://prod/app/*"` → server returns `subscription_id=42`
2. Server receives PUBLISH to: `"notice://prod/app/orders/created"`
3. Server sends NOTIFY: `[subscription_id=42][route="notice://prod/app/orders/created"][payload]`
4. Client looks up `subscription_id=42` → finds `[handler1, handler2]`
5. Client calls:
   - `handler1("notice://prod/app/orders/created", payload)`
   - `handler2("notice://prod/app/orders/created", payload)`

#### Pattern Matching

- `*` matches one segment (e.g., `notice://realm/*/events` matches `notice://realm/orders/events`)
- `**` matches zero or more segments (e.g., `notice://realm/**` matches all routes in realm)
- Exact routes (no wildcards) also supported
- Wildcard realms are valid (for example, `notice://*/orders/events`)
- The scheme must be `notice://`, segments must be non-empty, and wildcards
  must occupy whole segments. No subscription is created for an invalid
  pattern. Every grammar violation (empty pattern, wrong scheme, empty
  segment, partial-segment wildcard such as `ord*ers`, adjacent `**`
  segments, or a pattern over 4096 bytes or 64 segments) answers 3003
  `INVALID_PATTERN` with a message naming the violation, and a payload that
  cannot be decoded answers 3008 `BAD_REQUEST`. The session stays open, with
  and without authentication. A permission denial answers 3001 `UNAUTHORIZED`
- A session may retain at most 1,024 registrations total and 128 wildcard
  registrations. Duplicate `(session, original registration string)` requests
  are idempotent and checked before either limit; overflow returns 3004
  `SUBSCRIPTION_LIMIT`
- Matching is isolated by `RouteFamily`. Overlapping registrations remain
  independent and exact registrations have no precedence

#### Client-Side Multiplexing

**Key Design Principle:** One subscription per `(session, pattern)` on server, multiple handlers per subscription on client.

**What Happens When Multiple Handlers Subscribe to Same Pattern:**

```python
# User creates two handlers for same pattern
sub1 = client.notice_subscribe("notice://prod/app/*", handler1)
sub2 = client.notice_subscribe("notice://prod/app/*", handler2)

# Behind the scenes:
# - First subscribe: Client sends SUBSCRIBE to server, gets subscription_id=42
# - Second subscribe: Client reuses subscription_id=42, adds handler2 to local list
# - Server has ONE subscription (session_id, "notice://prod/app/*") → subscription_id=42
# - Client tracks: subscription_id=42 → [handler1, handler2]

# When message published to "notice://prod/app/orders":
# - Server sends ONE NOTIFY with subscription_id=42
# - Client demuxes locally: calls handler1(route, payload) then handler2(route, payload)
```

**Reference Counting for Unsubscribe:**

```python
sub1.unsubscribe()  # Client removes handler1 from local list
# subscription_id=42 still has handler2 registered
# NO UNSUBSCRIBE sent to server

sub2.unsubscribe()  # Client removes handler2 from local list
# subscription_id=42 now has zero handlers
# NOW client sends UNSUBSCRIBE(subscription_id=42) to server
```

**Benefits:**

- **Wire efficiency**: One NOTIFY per pattern match (not N duplicates)
- **Server simplicity**: No duplicate subscription tracking
- **Familiar pattern**: Same as local listener registration APIs

**Client Implementation Responsibilities:**

- Track map: `subscription_id → [handler1, handler2, ...]`
- Track map: `route_pattern → subscription_id` (for dedup)
- Reference count handlers per subscription
- Only send UNSUBSCRIBE when last handler removed

#### Usage Example

**Recommended User-Facing API (Subscription Object with Multiplexing):**

```python
# Client connects
client = FitzClient.connect_tcp("127.0.0.1:4091", jwt_token)

# Multiple handlers can subscribe to same pattern
sub1 = client.notice_subscribe(
    pattern="notice://prod/app/orders/*",
    handler=lambda route, payload: print(f"Handler1: {route}")
)

sub2 = client.notice_subscribe(
    pattern="notice://prod/app/orders/*",
    handler=lambda route, payload: print(f"Handler2: {route}")
)

# Behind scenes: Both share subscription_id=42 from server
# Client tracks: sub_id=42 → [handler1, handler2]

# When notification arrives, client calls both handlers
# (Server sent ONE NOTIFY, client demuxes locally)

# Unsubscribe individual handler
sub1.unsubscribe()  # Removes handler1, keeps handler2
# No server UNSUBSCRIBE sent yet (handler2 still active)

sub2.unsubscribe()  # Removes handler2 (last handler)
# NOW sends UNSUBSCRIBE(subscription_id=42) to server

# Publisher (stateless)
client.notice_publish(
    route="notice://prod/app/orders/created",
    payload=b'{"order_id": 123}'
)
```

**NoticeSubscription Object Implementation:**

```python
class NoticeClient:
    def __init__(self):
        self._subscriptions = {}  # subscription_id → [handlers]
        self._patterns = {}       # route_pattern → subscription_id
        self._handler_refs = {}   # handler → (subscription_id, pattern)

    def subscribe(self, pattern, handler):
        """Subscribe handler to pattern (may reuse existing subscription)"""
        # Check if already subscribed to this pattern
        if pattern in self._patterns:
            sub_id = self._patterns[pattern]
            self._subscriptions[sub_id].append(handler)
            self._handler_refs[id(handler)] = (sub_id, pattern)
            return NoticeSubscription(self, pattern, sub_id, handler)

        # New pattern - send SUBSCRIBE to server
        sub_id = self._send_subscribe_wire(pattern)  # Wire: [pattern_len][pattern]
        self._patterns[pattern] = sub_id
        self._subscriptions[sub_id] = [handler]
        self._handler_refs[id(handler)] = (sub_id, pattern)
        return NoticeSubscription(self, pattern, sub_id, handler)

    def _handle_notify(self, subscription_id, route, payload):
        """Called when NOTIFY frame arrives from server"""
        # Fan out to all local handlers for this subscription_id
        handlers = self._subscriptions.get(subscription_id, [])
        for handler in handlers:
            handler(route, payload)

    def _unsubscribe_handler(self, subscription_id, pattern, handler):
        """Remove specific handler (may unsubscribe from server)"""
        handlers = self._subscriptions.get(subscription_id, [])
        if handler in handlers:
            handlers.remove(handler)
            del self._handler_refs[id(handler)]

        # If no handlers left, unsubscribe from server
        if not handlers:
            self._send_unsubscribe_wire(subscription_id)  # Wire: [subscription_id]
            del self._subscriptions[subscription_id]
            del self._patterns[pattern]

class NoticeSubscription:
    def __init__(self, client, pattern, subscription_id, handler):
        self._client = client
        self._pattern = pattern              # Stored internally
        self._subscription_id = subscription_id  # From server
        self._handler = handler              # Specific handler

    def unsubscribe(self):
        """Remove this handler (may send UNSUBSCRIBE if last handler)"""
        self._client._unsubscribe_handler(
            self._subscription_id,
            self._pattern,
            self._handler
        )
```

**Wire Protocol (what actually goes on the wire):**

```
CLIENT → SERVER (first subscribe to pattern):
  SUBSCRIBE: [pattern_len]["notice://prod/app/*"]

SERVER → CLIENT:
  Response: [status=0][subscription_id=42]

CLIENT → SERVER (second subscribe to SAME pattern):
  (nothing sent - client reuses subscription_id=42 locally)

SERVER → CLIENT (when message published):
  NOTIFY: [subscription_id=42][route_len]["notice://prod/app/orders/created"][payload_len][payload]

CLIENT PROCESSING:
  - Looks up subscription_id=42 → finds [handler1, handler2]
  - Calls handler1(route, payload)
  - Calls handler2(route, payload)

CLIENT → SERVER (first unsubscribe):
  (nothing sent - handler2 still active locally)

CLIENT → SERVER (second unsubscribe, last handler removed):
  UNSUBSCRIBE: [subscription_id=42]
```

**Key Points:**

- User calls `client.subscribe(pattern, handler)` - simple, handler-focused API
- First subscribe to pattern sends SUBSCRIBE to server, gets `subscription_id`
- Subsequent subscribes to same pattern reuse server subscription, track handler locally
- NOTIFY includes `subscription_id` for client demux (NOT route pattern)
- Unsubscribe only sends to server when last handler removed (reference counting)
- Pattern: Familiar to local listener registration APIs

#### Semantics

- **Fire-and-Forget PUBLISH**: An accepted PUBLISH produces no response and no delivery confirmation. A PUBLISH rejected before fan-out receives a coded error frame (see PUBLISH Request).
- **Client-Side Multiplexing**: Server tracks one subscription per `(session, pattern)`. Client tracks multiple handlers per `subscription_id`. Server sends one NOTIFY per pattern match; client demuxes to all local handlers.
- **Idempotent SUBSCRIBE**: Duplicate SUBSCRIBE to same pattern returns same `subscription_id` (no duplicate server subscription created)
- **Delivery**: Best-effort; under backpressure, notifications may be dropped. A subscriber that reads too slowly loses messages, but one such subscriber does not cost the others any. Several of them can fill the memory that all sessions share for frames, and then any subscriber can lose messages
- **Ordering**: Delivered in publish order per subscription, also when messages in between are lost
- **Fanout**: Single publish reaches all matching subscriptions
- **Session-Scoped**: Subscriptions tied to connection; lost on disconnect
- **Acknowledgements & Retries**: `NOTIFY` frames are never acknowledged by clients and are never retried by the broker. Clients MUST NOT send acknowledgements for `NOTIFY` frames and MUST NOT expect guaranteed replay.
- **Toleration:** Clients **MUST** tolerate missed notifications across reconnects and transient backpressure periods.
- **Usage Guidance:** `NOTICE` is a **best-effort, non-durable** mechanism. **Clients MUST NOT use Notices for workflows that require acknowledgement, durability, or guaranteed delivery. Use Queue for work delivery that needs reservation and redelivery with best-effort persistence. Use RPC for live request/response when callers and workers can tolerate disconnect or broker-restart loss and retry explicitly at the application layer.**

##### Pattern Matching & Precedence

**Multiple pattern matches:**

- Single PUBLISH may match multiple subscriptions
- Each matching subscription receives NOTIFY
- No precedence or filtering (all matches deliver)

**Example:**

- Client subscribes to: `notice://prod/app/*`
- Client subscribes to: `notice://prod/**`
- Publish to: `notice://prod/app/orders`
- Result: Client receives 2 NOTIFY frames (one per subscription)

**Deduplication:**

- Server does NOT deduplicate across different subscriptions
- If client subscribes twice to same pattern: both reference same `subscription_id` (client-side multiplexing)
- Client SHOULD use reference counting to avoid premature unsubscribe

#### Error Codes (3xxx range)

- 3002 = ERR_INVALID_ROUTE
- 3003 = ERR_INVALID_PATTERN
- 3008 = ERR_BAD_REQUEST (undecodable payload, or a PUBLISH too large to deliver)
- 3004 = ERR_SUBSCRIPTION_LIMIT
- 3050 = ERR_TRANSPORT_CLOSED
- 3006 = ERR_BACKEND_ERROR
- 3005 = ERR_BUSY (retryable)

`ERR_BUSY` means the domain mailbox was full, or for an `ACK_REQUESTED` PUBLISH that too many notifications wait for delivery, and the request was never accepted. Nothing applied, so re-sending after a backoff is safe. `ERR_BACKEND_ERROR` has an indeterminate effect; retry only when the operation is idempotent or after verifying its outcome.
- 3001 = ERR_UNAUTHORIZED

#### Acceptance Tests

- subscribe to pattern, receive matching publications
- **client-side multiplexing**: two handlers subscribe to same pattern, both receive NOTIFY (client tracks, server sends one)
- **reference counting**: unsubscribe first handler doesn't send UNSUBSCRIBE to server; unsubscribe second handler (last) sends UNSUBSCRIBE
- **idempotent subscribe**: second SUBSCRIBE to same pattern returns same `subscription_id`
- publish with no subscribers returns ok; an `ACK_REQUESTED` publish that the broker refuses for every subscriber answers `BUSY`; one that only some subscribers miss returns ok
- one subscriber that stops reading does not cost another subscriber messages
- a request that cannot be decoded answers `BAD_REQUEST`
- unsubscribe stops delivery, except for messages that were already queued for the connection
- wildcard patterns match correctly (`*` single segment, `**` multi-segment)
- exact routes work without wildcards

### Stream Domain (Durable Append-Only Logs)

**Purpose:** Durable append-only records with optimistic concurrency at BEGIN and commit-time sequencing for resource, area, and realm order. Clients MAY attach an optional immutable discriminator to each append for server-side filtered replay, and replay responses MAY include synthetic delivery markers for skipped committed offsets.

#### Workflow Profiles

Stream supports two client workflow profiles through the same wire operations.

**Event-sourced aggregate streams:** Clients MAY model one stream resource as one aggregate history, using `resource_offset` as the aggregate revision. A command that produces multiple domain events should `BEGIN`, `APPEND` each event with consecutive `expected_offset` values, and `COMMIT` the batch atomically. A stale `expected_offset` is a concurrency conflict: clients should `READ` the exact resource, optionally inspect `LAST` or `GET_METADATA`, rebuild their aggregate state, and retry with the current next offset. Event metadata remains opaque client data; the optional discriminator is a replay sidecar for server-side filtering, not a server-owned event schema.

**General append/replay streams:** Clients MAY use resources as durable logs or feeds and replay exact resource, area wildcard, or realm wildcard histories from client-owned offsets. `READ` returns cursor data for the response, but Fitz does not own consumer checkpoints. Clients that need projection progress, catch-up state, or subscription recovery must persist that state themselves. Live `SUBSCRIBE` delivers notifications only for active subscriptions and is not a replay cursor.

Stream is not a queue, a broker-managed consumer group system, an exactly-once command processor, or a duplicate-suppression layer. Clients that need idempotency should include their own command/event identifiers in body or metadata and enforce that policy in their application state.

#### Message Types

| Type | Name         | Direction                  |
| ---: | ------------ | -------------------------- |
|  600 | BEGIN        | Client → Server            |
|  601 | APPEND       | Client → Server            |
|  602 | COMMIT       | Client → Server            |
|  603 | ROLLBACK     | Client → Server            |
|  604 | READ         | Client → Server            |
|  605 | LAST         | Client → Server            |
|  606 | GET_METADATA | Client → Server            |
|  607 | SUBSCRIBE    | Client → Server            |
|  608 | UNSUBSCRIBE  | Client → Server            |
|  609 | NOTIFY       | Server → Client (delivery) |
|  610 | DROP         | Client → Server            |

Standalone [DROP](stream-drop.md) destructively removes selected history and
resets offsets within the selected scope. Existing message layouts are unchanged.

#### Error envelope

Every Stream request error, READ included, uses the common envelope
`[u8 status=1][u16 BE code][u8 class][u8 effect][string message]` from
[error-codes.md](error-codes.md). Success and NOTIFY layouts are unchanged.
Codes are stable; messages are diagnostic. Unclassified backend failures use
`2006` BACKEND with effect INDETERMINATE, never an inferred concurrency
conflict. A request that the broker refuses before storage answers
NOT_APPLIED: `2002` INVALID_ROUTE or `2003` INVALID_PATTERN for its route, and
`2008` BAD_REQUEST for a payload that cannot be decoded, a COMMIT without
events, a batch over the size limit, or a field with an invalid value. The
connection stays open.

#### BEGIN Request

```
[u32 BE]  route_len
[bytes]   route
[u8]      has_ingest_metadata (0 or 1)
[u32 BE]  ingest_metadata_len (if has_ingest_metadata=1)
[bytes]   ingest_metadata
Response (status=0):
  [u8]     0
  [u64 BE] session_id
  [u32 BE] data_len
  [bytes]  data (broker-defined opaque bytes; clients MUST treat as opaque and MAY ignore)
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

`route` names one resource with exactly three segments,
`stream://{realm}/{area}/{resource}`. Any other route answers `2002`
INVALID_ROUTE. The broker does not shorten a longer route.

BEGIN creates a session only. Optimistic concurrency is enforced when appending records.

#### APPEND Request

```
[u64 BE]  session_id
[u64 BE]  expected_offset
[u32 BE]  body_len
[bytes]   body
[u8]      has_metadata
[u32 BE]  metadata_len (if has_metadata=1)
[bytes]   metadata
[u8]      has_discriminator
[u32 BE]  discriminator_len (if has_discriminator=1)
[bytes]   discriminator
Response (status=0):
  [u8]     0
  [u32 BE] data_len
  [bytes]  data
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

**expected_offset (OCC):** Clients MUST send `expected_offset` on every APPEND. It is the client's view of the stream's next write offset for that route (0 for a new stream). Servers MUST enforce it: if `expected_offset` does not match the server's next offset for that route, the server MUST reject the append with status=1 and code `2050`. COMMIT MUST also return `2050` when a competing commit invalidates a staged batch. Clients MUST classify conflicts by code, independently of message wording. The application decides whether to reload and execute a new command; SDKs MUST NOT automatically retry APPEND or COMMIT.

**Optional discriminator:** Clients MAY include an immutable discriminator string on APPEND. The broker stores it as a replay sidecar and uses it only for filtered reads. Clients that do not need filtered replay SHOULD omit it.

**Event size:** `body_len + metadata_len` MUST NOT exceed **400 KiB
(409,600 bytes)**. APPEND accepts exactly that size and rejects one byte
more with `2008 BAD_REQUEST / NOT_APPLIED`. The discriminator does not count
toward this event-payload limit, but it still counts toward configured
append-batch and ingress-frame limits.
The minimum configurable message size is 512 KiB, so every accepted event
can be replayed with a valid route up to 4,096 bytes plus response metadata.
READ pages respect the deployment's advertised `max_message_bytes`; a page
that fills the budget returns a continuation cursor without skipping events.

**Design Note:** The `data` field in Stream responses carries broker-defined metadata (e.g., current watermark, stream info). Clients MUST parse past it (read `data_len` bytes) but SHOULD NOT interpret its contents unless broker documentation specifies a schema.

**Design Note:** `session_id` is `u64` (not string), returned from BEGIN response.

#### COMMIT Request

```
[u64 BE]  session_id
[u8]      mode (0=Buffered, 1=Sync)
Response (status=0):
  [u8]     0
  [u32 BE] data_len
  [bytes]  data
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

**Commit Modes:**

The mode byte is required on the wire. A COMMIT without it, or with any value
other than 0 or 1, is rejected before the session is touched. An SDK may offer
a convenience default in its API, but it must always encode the byte, and its
documentation must name the mode it defaults to, because the choice is the
durability contract.

- **Sync (mode=1)**: COMMIT uses the broker's sync write policy before success is returned. Stronger crash durability.
- **Buffered (mode=0)**: COMMIT uses the broker's buffered write policy. Best-effort durability until the buffered write is persisted.

#### ROLLBACK Request

```
[u64 BE]  session_id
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

#### READ Request

```
[u32 BE]  route_len
[bytes]   route
[u64 BE]  from_offset
[u64 BE]  limit
[u8]      has_max_bytes
[u64 BE]  max_bytes (if present)
[u8]      has_filter
[u32 BE]  filter_len (if has_filter=1)
[bytes]   filter (StreamFilterSet codec)
[u8]      has_cursor_fingerprint (optional trailing field)
[u64 BE]  cursor_fingerprint (if has_cursor_fingerprint=1)
[u8]      has_captured_watermark (optional trailing field)
[u64 BE]  captured_watermark (if has_captured_watermark=1)
Response (status=0):
  [u8]     0
  [u8]     has_session_id = 0
  [u32 BE] data_len
  [bytes]  read_page_data
Response (status=1):
  [u8]     1
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

**Optional filter:** Clients MAY include a `StreamFilterSet` to request server-side replay filtering. The filter is carried as an optional bytes field after `max_bytes`: a 1-byte presence flag, a u32 BE length when present, and the raw filter payload. The filter payload uses Fitz's custom fixed-field stream filter codec and is conjunctive: all clauses must match the record discriminator.

**StreamFilterSet codec:**

```
[u8]      marker_0 = 0
[u8]      marker_1 = 0xF1
[u32 BE]  clause_count
repeat clause_count times:
  [u8]      clause_tag
  clause payload
```

Clause payloads:

- `0` = Equals: `[u32 BE string_len][bytes utf8]`
- `1` = NotEquals: `[u32 BE string_len][bytes utf8]`
- `2` = StartsWith: `[u32 BE string_len][bytes utf8]`
- `3` = AnyOf: `[u32 BE value_count][repeat value_count times: u32 BE string_len + bytes utf8]`

Missing discriminators are treated as empty strings for matching. Unsupported marker/version and malformed payloads return typed stream errors instead of closing the connection.

**Read page:** On success, the `data` payload is a count-prefixed sequence of
route-prefixed tagged delivery items followed by the read cursor:

```
[u32 BE] item_count
repeat item_count times:
  [u32 BE] concrete_route_len
  [bytes]  concrete_route
  [u8]     item_tag
  if item_tag = 0 (event):
    [u64 BE] resource_offset
    [u8]     has_area_offset
    [u64 BE] area_offset (if has_area_offset=1)
    [u8]     has_realm_offset
    [u64 BE] realm_offset (if has_realm_offset=1)
    [u32 BE] body_len
    [bytes]  body
    [u8]     has_metadata
    [u32 BE] metadata_len (if has_metadata=1)
    [bytes]  metadata (if has_metadata=1)
    [u64 BE] created_at
  if item_tag = 1 (filtered offset):
    [u64 BE] offset
    [u8]     reason
  if item_tag = 2 (filtered range):
    [u64 BE] from_offset
    [u64 BE] to_offset
    [u8]     reason
[u64 BE] last_resource_offset
[u8]     has_last_area_offset
[u64 BE] last_area_offset (if has_last_area_offset=1)
[u8]     has_last_realm_offset
[u64 BE] last_realm_offset (if has_last_realm_offset=1)
[u8]     has_more (0=false, 1=true)
```

That is the compatibility layout for resource-, area-, and realm-scoped READ.
For a global-scope selector, the response uses the extended layout:

- event records add `[u8 has_global_offset][u64 BE global_offset]` immediately
  after the optional realm offset;
- the cursor adds `[u8 has_last_global_offset][u64 BE last_global_offset]`
  immediately before `has_more`; and
- the cursor adds optional `cursor_fingerprint` and `captured_watermark` u64
  fields immediately after `has_more`. Both are absent (flag 0) on a page with
  `has_more=false`.

The global fields are always decoded according to selector scope, not by
probing the payload. LAST and resource-, area-, and realm-scoped READ never
contain them. Existing READ requests may omit the two trailing continuation
fields. A client continuing a global read echoes both values from the prior
page. A page with `has_more=false` ends the read; there is nothing to continue.

The concrete route is always present, including for exact resource reads. Tag
`0` is an event record, tag `1` is a filtered offset, and tag `2` is a filtered
range. Filter reason `0` means unspecified, `1` means server filter, `2` means
permission, and `3` means projection. Optional flags are exactly `0` or `1`.
Clients MAY expose the raw page or flatten event-only results, but every public
item and record MUST retain its concrete route and cursor progress. All fields
above are inside the single length-prefixed `read_page_data` value; one READ
request produces one response page.

READ and SUBSCRIBE accept the same finite selector matrix:
`stream://{realm}/{area}/{resource}`, `stream://{realm}/{area}/*`,
`stream://{realm}/*/{resource}`, `stream://{realm}/*/*` (or
`stream://{realm}/**`), `stream://*/{area}/{resource}`,
`stream://*/{area}/*`, `stream://*/*/{resource}`, and `stream://*/*/*` (or
`stream://**`). SUBSCRIBE NOTIFY payloads carry the matched concrete route.

**Cursor:** `ReadCursor` is response metadata that advances with every committed offset the broker considers during replay, including filtered markers. It is not a durable broker-side resume token.

#### Client replay and follow contract

The versioned machine-readable client contract is
[`stream-read-conformance.json`](./stream-read-conformance.json). Clients MUST
validate selector classification and replay progress against that fixture.

A high-level read API requires an explicit starting offset and mode. `replay`
issues READ until the first `has_more=false` response, yields that terminal
batch, and completes. `follow` establishes SUBSCRIBE before its initial READ,
drains through `has_more=false`, then waits for a commit or reconnect wake.
Subscribing first prevents a lost commit between catch-up and subscription.
A global read ends with `has_more=false`: the next READ omits both continuation
fields. One that carries them never returns an event committed after page one.

Every successful page is observable as one batch, including filtered-only
pages and empty pages whose cursor advances. A batch contains all tagged items,
the event-only record view, the requested offset, the next durable client
offset derived from the selector's cursor axis, and `caughtUp`.

The next offset is the last examined offset on the selector's own axis plus one.
**When that axis is absent, a client MUST retain the requested offset and MUST
NOT use another axis instead.** A READ at or past the end of its axis, or with a
zero limit, examines nothing and does not move the client:

- Area, realm, and global axes carry `from_offset - 1`. The axis is absent when
  `from_offset` is 0. `last_resource_offset` is 0 on these pages and says
  nothing about the selector.
- `last_resource_offset` is always present on the wire, so an exact resource
  read carries `from_offset - 1`, and 0 when `from_offset` is 0. That 0 also
  names a page that examined offset 0. `last_area_offset` tells them apart: the
  broker sets it whenever an exact resource page examined a record. **A client
  MUST retain the requested offset when an exact resource page has no
  `last_area_offset`.** Adding one to `last_resource_offset` there skips the
  first event of a stream that was empty when it was read.

Brokers through 0.5.4 returned `from_offset` itself on such pages, on the
resource, area, and realm axes. The resource rule above is also correct for
them. A client that must support them also retains the requested offset when an
area or realm page has no items, has `has_more=false`, and names exactly
`from_offset`. The `emptyPages` cases in the fixture list the expected values.

Continuation fingerprint and captured watermark fields are protocol-private.
Clients carry them from a global page with `has_more=true` to the next READ and
do not expose them as application resume tokens. **Brokers through 0.5.4 also set
them on the last page. A client that supports those brokers MUST drop them there,
or its follow never sees a later event.** The broker answers `2008` BAD_REQUEST
when they do not belong to the READ or were issued before the broker restarted;
brokers through 0.5.4 answer `2006` with an indeterminate effect. In both cases
the client omits both and starts a new read at its next offset. Two consecutive
`has_more=true` responses with the same applicable cursor position are a
non-retryable stalled read even if private continuation values rotate. This
permits one empty continuation page while bounding a malformed broker loop.

Cancellation, iterator return, reconnect failure, decode failure, and other
terminal failures release a live subscription. Explicit unsubscribe operations
surface broker errors; automatic iterator disposal is best effort.

#### LAST Request

```
[u32 BE]  route_len
[bytes]   route
Response: status byte + data
```

`route` names one resource. A selector with `*` as its area or resource, or an
alias of one such as `stream://{realm}/**`, answers success without data.
`stream://*/{area}/{resource}` answers `2002` INVALID_ROUTE. A malformed route,
such as one with a fourth segment, answers `2003` INVALID_PATTERN.

#### GET_METADATA Request

```
[u32 BE]  route_len
[bytes]   route
Response: status byte + data
```

`route` is a concrete resource or an area/realm pattern. The response `data`
layouts are in [stream-metadata.md](stream-metadata.md).

#### Usage Example

**Recommended User-Facing API (StreamSession Object):**

```python
# Client connects
client = FitzClient.connect_tcp("127.0.0.1:4091", jwt_token)

# BEGIN returns a StreamSession object
session = client.stream_begin(
    route="stream://prod/app/events"
)

# Session methods are slim - no route or session_id needed in API
session.append(0, b"event_data_1", discriminator="proj.alpha")
session.append(1, b"event_data_2")
session.commit(mode=CommitMode.Sync)

# Or rollback
session.rollback()

# Read from stream (stateless - no session needed)
records = client.stream_read(
    route="stream://prod/app/events",
    from_offset=100,
    limit=10,
    filter=StreamFilterSet(
        clauses=[StreamFilterClause.Equals("proj.alpha")]
    )
)
```

**StreamSession Object Implementation:**

```python
class StreamSession:
    def __init__(self, client, route, session_id):
        self._client = client
        self._route = route         # Stored internally
        self._session_id = session_id  # Stored internally

    def append(self, expected_offset, body, metadata=None, discriminator=None):
        """Slim API - route/session_id hidden from user"""
        # Wire protocol: packs session_id + expected_offset + body + optional metadata + optional discriminator
        return self._client._send_stream_append(
            self._session_id,
            expected_offset,
            body,
            metadata,
            discriminator,
        )

    def commit(self, mode=CommitMode.Sync):
        """Commit session"""
        # Wire: [session_id][mode]
        return self._client._send_stream_commit(
            self._session_id,
            mode
        )

    def rollback(self):
        """Rollback session"""
        # Wire: [session_id]
        return self._client._send_stream_rollback(
            self._session_id
        )
```

**Wire Protocol (what actually happens):**

- `BEGIN`: `[route_len][route][...] → returns session_id`
- `APPEND`: `[session_id][expected_offset][body_len][body][optional metadata][optional discriminator]`
- `COMMIT`: `[session_id][mode]`
- `ROLLBACK`: `[session_id]`
- `READ`: `[route_len][route][from_offset][limit][optional max_bytes][optional filter]` (stateless)

**Key Points:**

- User calls `session.append(expected_offset, data)` - simple, focused on data and sequencing
- BEGIN binds `session_id` to exactly one stream resource on the broker
- APPEND/COMMIT/ROLLBACK are session-scoped, not stateless route-scoped operations
- Connection loss aborts the append session; clients must begin a new session after reconnect

#### Semantics

- **Atomicity**: Appends are atomic; partial writes never visible
- **Ordering**: Records strictly ordered by offset within resource
- **Commit-Time Global Order**: Area and realm offsets are assigned durably at COMMIT time and remain monotonic across restart, except for deliberate scope resets by [DROP](stream-drop.md).
- **Watermarks**: Reads stop at the current committed watermark; reading past it returns an empty success
- **Optimistic Concurrency**: `expected_offset` on APPEND prevents lost updates
- **Filtered Replay**: `StreamFilterSet` clauses are conjunctive and operate on the optional append discriminator sidecar
- **Persistence**: Sync commits wait for the configured local or cloud persistence boundary; Buffered commits can lose recent writes on a crash. The family-global watermark that gates global-scope reads is advanced after the commit and retried on failure, so a Sync COMMIT can be acknowledged briefly before global-scope visibility catches up; the records themselves are already durable and recovery rebuilds the frontier from committed pages.
- **Isolation**: Only one active append session exists per resource at a time; subscriptions are separate live session-scoped state
- **Resume Model**: Clients track resume offsets locally; `ReadCursor` is response metadata, not a durable broker cursor

#### Error Codes (2xxx)

Every Stream operation, READ included, uses the common envelope
`[status=1][u16 BE code][u8 class][u8 effect][string message]`. Never infer a
code from message wording.

- 2050 = ERR_CONCURRENCY_CONFLICT (expected_offset mismatch, DROP fence, or an active append session blocking DROP)
- 2051 = ERR_SESSION_ALREADY_ACTIVE
- 2052 = ERR_SESSION_NOT_FOUND
- 2053 = ERR_INVALID_READ_BOUND
- 2054 = ERR_RESOURCE_NOT_FOUND
- 2055 = ERR_STREAM_FILTER_UNSUPPORTED_VERSION (read filter marker/version is not supported by this broker)
- 2056 = ERR_STREAM_FILTER_INVALID_PAYLOAD (read filter payload malformed)
- 2001 = ERR_UNAUTHORIZED
- 2002 = ERR_INVALID_ROUTE (BEGIN or DROP names a route the operation does not accept, LAST or GET_METADATA a selector it does not support, or any of these or READ a reserved area `__realm__` or resource `__area__`, such as `stream://acme/__realm__/x`; this holds for an exact resource, while READ, LAST and GET_METADATA on `stream://acme/__realm__/*` succeed)
- 2003 = ERR_INVALID_PATTERN (malformed selector in READ, LAST, GET_METADATA, SUBSCRIBE or UNSUBSCRIBE)
- 2008 = ERR_BAD_REQUEST (undecodable payload, a field with an invalid value, a COMMIT without events, or a batch over the size limit)
- 2004 = ERR_SUBSCRIPTION_LIMIT
- 2006 = ERR_BACKEND_ERROR
- 2007 = ERR_TIMEOUT (accepted, outcome indeterminate)
- 2057 = ERR_READ_RESPONSE_TOO_LARGE (a single record's wire-encoded size alone exceeds `max_message_bytes` from HELLO and can never be returned by any READ call at that offset; this is distinct from `max_bytes` pagination, which stops a page early instead of failing)
- 2005 = ERR_BUSY (retryable)

`ERR_BUSY` means the domain mailbox was full and the request was never accepted. Nothing applied, so re-sending after a backoff is safe. `ERR_BACKEND_ERROR` and `ERR_TIMEOUT` have indeterminate effects; retry only when the operation is idempotent or after verifying its outcome. `ERR_TIMEOUT` retains the accepted operation's deadline failure class. To verify a COMMIT or DROP, use READ, LAST or GET_METADATA: the broker settles the earlier write before it serves them, so a success shows the final outcome, and they fail while storage cannot tell. A COMMIT retried in the same session never stores its events twice: it answers 2050 if the first one was applied.

#### Acceptance Tests

- begin/append/commit cycle
- read returns records in offset order
- read beyond watermark returns an empty success
- append with mismatched expected_offset fails
- rollback discards uncommitted appends
- disconnect cleanup aborts abandoned append sessions
- only one active append session per resource is allowed at a time

#### Stream SUBSCRIBE (607)

Subscribe to stream change notifications for a route pattern.

The request is `[u32 BE route_pattern_len][bytes route_pattern]`. Success
returns `[u8 status=0][u8 has_subscription_id=1][u64 BE subscription_id]
[u32 BE data_len=0]`. When Wire 3 capability 4 (`stream_gap_sequence`) is
negotiated, the broker appends the selector's next `seq` as a trailing u64
after `data_len`. Without capability 4, the response remains byte-for-byte
unchanged. Full ACK and notification details are in
[Stream notifications](stream-notifications.md).

Subscriptions are session-scoped. Reconnect creates a fresh registration;
SUBSCRIBE is not a replay cursor. A well-formed selector unsupported by
GET_METADATA returns `2002 INVALID_ROUTE`. A malformed selector returns
`2003 INVALID_PATTERN` from SUBSCRIBE, UNSUBSCRIBE, READ, LAST, and
GET_METADATA. None of these closes the session.
See [Stream notifications](stream-notifications.md) for selector examples and
sequence recovery limits.

- Pattern matching uses the finite Stream selector matrix defined in the
  Stream route design. A session may retain up to 10,000 registrations by
  default under a broker-wide byte budget; duplicate registrations are
  idempotent. Matching is isolated by `RouteFamily`.

#### Stream UNSUBSCRIBE (608)

Unsubscribe from stream change notifications.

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

#### Stream NOTIFY (609) — Server to Client

Server pushes a stream change notification to a subscriber.

```
[u64 BE]  subscription_id
[u32 BE]  route_len
[bytes]   route (exact resource route, not subscription pattern)
[u32 BE]  payload_len
[bytes]   payload (JSON)
```

**Payload Schemas:**

Commit notification (one or more records committed):
```json
{
  "event": "committed",
  "first_resource_offset": <u64>,
  "last_resource_offset": <u64>,
  "first_area_offset": <u64>,
  "last_area_offset": <u64>,
  "first_realm_offset": <u64>,
  "last_realm_offset": <u64>,
  "first_global_offset": <u64>,
  "last_global_offset": <u64>,
  "batch_size": <u32>,
  "seq": <u64>
}
```

**Delivery Semantics:**
- Notifications are best effort. Backpressure can drop a hint. Clients
  advance checkpoints through durable reads.
- Exact notifications are eligible when the resource commit becomes visible.
  Wildcard notifications wait for the area, realm, or global watermark
  governing the selector.
- Disconnect ends all registrations. Clients register again after reconnect.
- `subscription_id` identifies the matching registration.
- `seq` is an additive JSON field. Its selector scope, negotiated SUBSCRIBE
  acknowledgment, gap interpretation, and known detection limits are specified
  in [Stream notifications](stream-notifications.md).
