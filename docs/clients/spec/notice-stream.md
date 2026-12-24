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

1. Client subscribes: `"notice://prod/app/**"` → server returns `subscription_id=42`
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

This part has moved to its own page: [Stream domain](stream.md).
