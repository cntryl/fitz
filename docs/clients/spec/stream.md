### Stream Domain (Durable Append-Only Logs)

**Purpose:** Durable append-only records with optimistic concurrency at BEGIN and commit-time sequencing for resource, area, and realm order. Clients MAY attach an optional immutable discriminator to each append for server-side filtered replay, and replay responses MAY include synthetic delivery markers for skipped committed offsets.

#### Workflow Profiles

Stream supports two client workflow profiles through the same wire operations.

**Event-sourced aggregate streams:** Clients MAY model one stream resource as one aggregate history, using `resource_offset` as the aggregate revision. A command that produces multiple domain events should `BEGIN`, `APPEND` each event with consecutive `expected_offset` values, and `COMMIT` the batch atomically. A stale `expected_offset` is a concurrency conflict: clients should `READ` the exact resource, optionally inspect `LAST` or `GET_METADATA`, rebuild their aggregate state, and retry with the current next offset. Event metadata remains opaque client data; the optional discriminator is a replay sidecar for server-side filtering, not a server-owned event schema.

**General append/replay streams:** Clients MAY use resources as durable logs or feeds and replay exact resource, area wildcard, or realm wildcard histories from client-owned offsets. `READ` returns cursor data for the response, but Fitz does not own consumer checkpoints. Clients that need projection progress, catch-up state, or subscription recovery must persist that state themselves. Live `SUBSCRIBE` delivers notifications only for active subscriptions and is not a replay cursor.

Stream is not a queue, a broker-managed consumer group system, an exactly-once command processor, or a duplicate-suppression layer. Clients that need idempotency should include their own command/event identifiers in body or metadata and enforce that policy in their application state.

#### Concurrent requests

A pending Sync COMMIT delays exact READ, LAST and GET_METADATA on its resource.
Other resources remain available, including on the same connection. Area,
realm and global reads return the previously committed prefix. This also
applies to inline and registered filters. An existing global continuation keeps
its original snapshot. RELEASE retires the handle immediately for new reads.
An earlier deferred read keeps its filter until it finishes.

An accepted timeout leaves the commit outcome unknown. Verify the exact
resource before retrying. Verification may fail until storage settles. A
reconnected client starts a new session. When pipelining writes, use the
negotiated COMMIT write count to detect a refused APPEND.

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
|  611 | REGISTER_READ_FILTER | Client → Server |
|  612 | RELEASE_READ_FILTER | Client → Server |
|  613 | READ_WITH_FILTER | Client → Server |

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

A crash can lose recent Buffered events that readers have already received. New
events never get the global offsets of lost ones, so a global position saved
before the crash stays valid. Resource, area and realm offsets of lost events
are used again. A reader that saved a position behind lost events in one of
these scopes would miss the events that replace them. Use Sync when such a
position must stay valid across a crash.

**COMMIT after a refused APPEND:** Without a write count, send COMMIT only
after every APPEND of the session was answered with success. COMMIT can
otherwise succeed with just the accepted prefix. APPENDs after a refusal can also fail with
`2050` because their offsets skip the missing event. If no APPEND was accepted,
COMMIT answers `2008`.

With [capability 6](extension-registry.md#commit_write_count), a client can
put the intended number of APPENDs in COMMIT extension field 2 as a big-endian
u64. The broker compares the count with the number of staged events before
either Buffered or Sync COMMIT can store them. If the counts differ, COMMIT
answers `2058` (WRITE_COUNT_MISMATCH, NOT_APPLIED). The append session stays
open for ROLLBACK or further APPENDs. A matching count of zero still gives
the empty-batch error `2008`.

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

The broker also checks the stored payloads of the events that a filter leaves
out. So that one READ cannot load any number of them, it ends the page with
`has_more=true` once it has loaded eight times `max_message_bytes` of payloads
that are stored on their own, which are those above 16 KiB. Such a page can have
fewer items than `limit` and `max_bytes` allow, and no matching event. Its cursor
always advances, and the client continues from there as usual.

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

#### Registered READ filters

Wire 3 capability 7, `stream_read_filter_ref`, enables three correlated
operations. All integers use the same byte order as READ.

| Operation | Request | Success data |
| --- | --- | --- |
| REGISTER_READ_FILTER (611) | `[u32 length][StreamFilterSet bytes]` | 16 opaque handle bytes |
| RELEASE_READ_FILTER (612) | `[16-byte handle]` | Empty |
| READ_WITH_FILTER (613) | READ fields with the entire optional filter field replaced by `[16-byte handle]` | The same page format as READ |

The success envelope is `[u8 status=0][u8 has_session_id=0][u32 data_len][bytes data]`.
The operations require capability 7 on both peers. Clients can use inline READ
independently of this capability.

Handles belong to the live connection and broker-assigned route family.
Registering byte-identical filter data in that connection returns the same
handle. RELEASE retires the registration and succeeds for a well-formed handle
that is already absent. Disconnect retires all handles from that connection.
At capacity, the broker rejects a new registration and existing handles remain
valid. See [resource limits](../../operations/resource-limits.md#stream-read-filters).

The broker authorizes the requested selector on each READ_WITH_FILTER. An
invalid reference returns 2059 before executing the read or producing a page
cursor. Global cursors bind to the encoded effective filter, so a continuation
can use inline bytes or another live handle for the same bytes. Trace contexts
follow the same rules as READ.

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
request produces one response page. An extension field can add the
[stored trace contexts](extension-registry.md#stored-trace-contexts) to it.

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
- **Commit-Time Global Order**: Area and realm offsets are assigned at COMMIT time and become as durable as the events. They remain monotonic across restart, except for deliberate scope resets by [DROP](stream-drop.md) and for Buffered events lost in a crash.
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
- 2008 = ERR_BAD_REQUEST (undecodable payload, a field with an invalid value, a COMMIT without events, or a batch over the size limit or larger than storage accepts; split the batch)
- 2004 = ERR_SUBSCRIPTION_LIMIT
- 2006 = ERR_BACKEND_ERROR
- 2007 = ERR_TIMEOUT (accepted, outcome indeterminate)
- 2057 = ERR_READ_RESPONSE_TOO_LARGE (a single record's wire-encoded size alone exceeds `max_message_bytes` from HELLO and can never be returned by any READ call at that offset; this is distinct from `max_bytes` pagination, which stops a page early instead of failing)
- 2058 = ERR_WRITE_COUNT_MISMATCH (the append session stays open)
- 2059 = ERR_FILTER_REFERENCE_INVALID (the handle is unavailable to this connection)
- 2060 = ERR_FILTER_REGISTRATION_LIMIT (a filter, session, or broker quota was reached)
- 2005 = ERR_BUSY (retryable)

`ERR_BUSY` means the request was refused before admission. Nothing applied, so re-sending after a backoff is safe. `ERR_BACKEND_ERROR` and `ERR_TIMEOUT` have indeterminate effects; retry only when the operation is idempotent or after verifying its outcome. `ERR_TIMEOUT` retains the accepted operation's deadline failure class. To verify a COMMIT or DROP, use READ, LAST or GET_METADATA: the broker settles the earlier write before it serves them, so a success shows the final outcome, and they fail while storage cannot tell. A COMMIT retried in the same session never stores its events twice: it answers 2050 if the first one was applied.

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
