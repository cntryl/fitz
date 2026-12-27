# Lease Domain Spec

### Lease Domain (Ephemeral Exclusive Coordination with Queueing)

**Purpose:** In-memory exclusive leases for single-broker coordination with optional FIFO queue-based acquisition, process-local fencing tokens, and configurable wait timeouts.

**Key Concepts:**
- **Lease**: A scarce resource identified by route (lease://realm/area/resource)
- **Fencing Token (`u64`)**: Server-generated opaque value that is only meaningful within the current broker process
- **Owner ID**: String identifier for the holder
- **TTL (Time-to-Live)**: Server-enforced expiration in seconds
- **Queueing**: Optional FIFO wait for availability with timeout
- **Route Partitioned**: Each route has independent lease state

**Route Form:** every `route` and `pattern` in a Lease request starts with
exactly `lease://`, in lowercase, followed by non-empty segments separated by
single `/` characters, and is at most 4,096 bytes. The broker does not add a
missing scheme or drop an extra `/`: a bare `realm/area/resource`, another
scheme, or different capitalization is refused. `ACQUIRE`, `RENEW`, `RELEASE`,
and `QUERY` answer 5008, and `SUBSCRIBE`, `UNSUBSCRIBE`, and `LIST` answer 5003.
The connection stays open.

#### Message Types

| Type | Name    | Semantics |
| ---: | ------- | --- |
|  400 | ACQUIRE | Request exclusive ownership with optional wait |
|  401 | RENEW   | Extend lease expiration; fencing token is unchanged |
|  402 | RELEASE | Relinquish lease, grant to next waiter |
|  403 | QUERY   | Inspect current holder and waiter count |
|  407 | SUBSCRIBE | Register a live watch on an exact route or a wildcard selector |
|  408 | UNSUBSCRIBE | Remove a live watch |
|  409 | NOTIFY | Server-to-client lease change notification |
|  410 | LIST | Read the current held-lease inventory matching a selector |

#### ACQUIRE Request

```
[u32 BE]  route_len
[bytes]   route
[u32 BE]  owner_id_len
[bytes]   owner_id
[u64 BE]  ttl_secs
[u32 BE]  wait_seconds (optional, defaults to 0)
```

**Parameters:**
- `route`: Lease identity (e.g., `lease://realm/area/leader`)
- `owner_id`: String identifier for owner (e.g., `"node-1"`), at most 512 bytes.
  A longer `owner_id` is rejected (status=1, generic error envelope) before
  any lease state changes; this bound exists so `LIST` can always encode a
  held lease's `owner_id` well within one wire frame.
- `ttl_secs`: Server-enforced expiration duration (e.g., `60`)
- `wait_seconds`: Max time to wait if lease held by other owner
  - `0` (or omitted): Immediate fail if unavailable → response `HeldByOther`
  - `1-30`: Queue and wait up to N seconds → `Queued` intermediate response, then a grant, timeout, or error
  - Server enforces max 30 seconds per request

**Response (status=0, success):**
```
[u8]     0 (status)
[u8]     response_type (0=Acquired, 1=AlreadyHeld, 2=Queued, 3=AlreadyQueued)
[u64 BE] fencing_token
```

**Response (status=1, error):**
```
[u8]     1 (status)
[u16 BE] code
[u8]     class
[u8]     effect
[u32 BE] error_len
[bytes]  error_msg
```

#### RENEW Request

```
[u32 BE]  route_len
[bytes]   route
[u32 BE]  owner_id_len
[bytes]   owner_id
[u64 BE]  fencing_token
[u64 BE]  ttl_secs
```

**Design Notes:**
- `fencing_token` MUST be the lease's current token, and the caller MUST be its
  holder. See [Losing a lease](#losing-a-lease) for the answers otherwise
- The fencing token is unchanged on successful renewal — it identifies the
  current ownership epoch and advances only on a new ACQUIRE, never on RENEW

**Response (status=0, success):**
```
[u8]     0 (status)
[u64 BE] fencing_token
```

**Response (status=1, error):**
```
[u8]     1 (status)
[u16 BE] code
[u8]     class
[u8]     effect
[u32 BE] error_len
[bytes]  error_msg
```

#### RELEASE Request

```
[u32 BE]  route_len
[bytes]   route
[u32 BE]  owner_id_len
[bytes]   owner_id
[u64 BE]  fencing_token
```

**Design Notes:**
- `fencing_token` MUST be the lease's current token, and the caller MUST be its
  holder. This keeps a former holder from releasing the lease of the next one.
  See [Losing a lease](#losing-a-lease)
- Releasing a lease that is free, or that has expired, succeeds
- Server FIFO-grants next waiter (if any) immediately

**Response (status=0, success):**
```
[u8]     0 (status)
```

**Response (status=1, error):**
```
[u8]     1 (status)
[u16 BE] code
[u8]     class
[u8]     effect
[u32 BE] error_len
[bytes]  error_msg
```

#### QUERY Request

```
[u32 BE]  route_len
[bytes]   route
```

**Response (status=0, lease free):**
```
[u8]     0 (status)
[u8]     0 (has_holder=false)
[u32 BE] pending_waiters (always 0 when free)
```

**Response (status=0, lease held):**
```
[u8]     0 (status)
[u8]     1 (has_holder=true)
[u32 BE] owner_id_len
[bytes]  owner_id
[u64 BE] ttl_remaining_secs
[u32 BE] pending_waiters (count of clients waiting in queue)
```

- Here `owner_id` is scoped to the holding session: `session:{session_id}:{owner_id}`,
  or `session:{session_id}` when ACQUIRE passed an empty `owner_id`. The
  `HeldByOther` error message names the holder the same way. LIST reports the
  plain `owner_id` instead

**Response (status=1, error):**
```
[u8]     1 (status)
[u16 BE] code
[u8]     class
[u8]     effect
[u32 BE] error_len
[bytes]  error_msg
```

#### SUBSCRIBE Request

```
[u32 BE]  route_len
[bytes]   route
```

**Design Notes:**
- `route` accepts an exact `lease://{realm}/{area}/{resource}` route or a
  selector using the same generic whole-segment `*`/`**` grammar as the other
  wildcard-capable generic fixed-depth domains (KV, Queue, Schedule): the
  complete literal-or-`*` matrix over the three segments plus every valid
  non-adjacent `**` composition capable of matching three segments
- Partial wildcard tokens (`lock*`), a missing or wrong scheme, empty segments,
  and the wrong segment count are rejected with 5003 before any subscription
  state is retained; this applies identically to SUBSCRIBE and UNSUBSCRIBE
- Duplicate subscribe calls for the same `(session, original selector string)` return the existing `subscription_id`
- Subscriptions are session-scoped and are removed automatically on disconnect
- A session may retain at most 1,024 Lease subscriptions total and 128 wildcard
  subscriptions; both limits are checked after duplicate detection
- Watching a route, exact or via a wildcard selector, is read-only: it never
  grants, renews, extends, or releases that lease. Only exact `ACQUIRE`,
  `EXTEND`, and `RELEASE` change ownership

**Response (status=0, success):**
```
[u8]     0 (status)
[u64 BE] subscription_id
```

#### UNSUBSCRIBE Request

```
[u32 BE]  route_len
[bytes]   route
```

**Design Notes:**
- Unsubscribe is idempotent; removing a missing watch still returns success
- `route` must be the original selector string used to subscribe (exact route
  or wildcard pattern); the same grammar validation applies and invalid
  selectors return 5003

**Response (status=0, success):**
```
[u8]     0 (status)
```

#### NOTIFY (409) — Server to Client

```
[u64 BE]  subscription_id
[u32 BE]  route_len
[bytes]   route
[u32 BE]  payload_len (= 0 today)
```

**Design Notes:**
- `NOTIFY` is an inventory-invalidation hint, not a replayable event or a
  command. It is emitted once per matching registration (exact or wildcard)
  whenever the held-lease set changes for the concrete `route`: immediate
  acquisition of a previously unowned lease, a successful grant to a queued
  waiter, explicit release, TTL expiry, owner-session disconnect cleanup, or
  rollback of an acquisition whose response could not be delivered
- A successful RENEW does **not** emit `NOTIFY` by default — the held set and
  holder are unchanged, so broadcasting every renewal would be quadratic
  fanout for no membership change. QUERY and LIST already reflect the new
  expiry
- Failed, fenced, or merely-queued ACQUIRE attempts do not emit `NOTIFY`
- The payload is currently empty; `route` is always the exact concrete lease
  route, never a pattern, even when delivered to a wildcard registration
- Delivery is best-effort and is never acknowledged or retried; clients that
  need current state must reconcile with QUERY or LIST rather than trust
  `NOTIFY` as a complete or durable log

#### LIST Request

```
[u32 BE]  pattern_len
[bytes]   pattern
[u8]      has_cursor
[u64 BE]  snapshot_id   (present only when has_cursor = 1)
[u32 BE]  offset        (present only when has_cursor = 1)
[u32 BE]  limit         (0 = server default page size)
```

**Design Notes:**
- `pattern` accepts the same exact-or-wildcard grammar as SUBSCRIBE. An exact
  pattern is a zero-or-one-item read, answered directly from the current
  held-lease table (no scan, no cursor, always a single response)
- Default page size is 100 items; the server clamps any requested `limit` to
  at most 500
- The first call for one scan omits the cursor (`has_cursor = 0`). If the
  match set exceeds the page size, the response carries a continuation
  cursor; replay it verbatim (same `pattern`, its `snapshot_id`/`offset`) to
  fetch the next page. `offset` is the exact position the server issued —
  presenting a valid `snapshot_id` with any other offset (lower to replay
  items, higher to skip ahead) fails with error 5057, the same as an unknown
  cursor
- A wildcard scan is a true point-in-time snapshot, taken in full on the
  first call before any page is ever returned: concurrent acquire/release/
  expiry/renew activity elsewhere cannot add, remove, or change items
  already captured, so paging never produces duplicates or omissions. A
  selector matching more candidates than the server can capture in one pass
  fails outright with a generic error (status=1) asking the caller to narrow
  the selector, rather than silently doing unbounded work or filling the
  snapshot across multiple requests (which could no longer promise the same
  consistency). Only literal leading segments narrow the candidates: a scan of
  `lease://acme/jobs/*` examines that area alone, while `lease://*/jobs/*`
  examines the whole route family
- One session can keep 64 unfinished scans and 16 MiB of unserved items. Past
  either limit it loses its own least recently used scan. Past a broker-wide
  limit, the least recently used scan of any session is dropped, and a scan left
  idle for 300 seconds is dropped too. A dropped scan's cursor fails with error
  5057, and the scan can be restarted. If the unserved items alone exceed
  the session limit, increase the first page size or narrow the selector. If
  the page already fills its byte budget, narrow the selector.
  A continuation page counts toward the limits until the caller's mailbox
  accepts the reply. This leaves room to restore the page if delivery fails.
- A cursor reused with a different `pattern`, a different `RouteFamily`, an
  unknown or already-exhausted `snapshot_id`, or after a broker restart
  (snapshot IDs do not survive restart) fails explicitly with error 5057
  rather than silently restarting or narrowing the read
- Pending waiters are never included; only currently held, non-expired
  leases are returned
- `LIST` results are read-only observations. An item can never be turned
  into an owned Lease handle — only exact ACQUIRE/EXTEND/RELEASE change
  ownership
- `acquired_at` is for display only. The broker times leases on its monotonic
  clock, so this date moves if the broker's wall clock is corrected. Use
  `expires_in_secs` for timing and `holder_incarnation` to tell holders apart
- Long-running fleet managers should periodically re-`LIST` even while
  subscribed: `NOTIFY` is a best-effort hint, not a durable or replayable log

**Response (status=0, success):**
```
[u8]      0 (status)
[u32 BE]  item_count
repeated item_count times:
  [u32 BE]  route_len
  [bytes]   route
  [u32 BE]  owner_id_len
  [bytes]   owner_id            (logical owner_id the caller passed to ACQUIRE, never a raw session ID)
  [u64 BE]  holder_incarnation  (opaque; stable for one live session, distinct across sessions/reconnects)
  [u32 BE]  acquired_at_len
  [bytes]   acquired_at         (RFC 3339 timestamp, for display only)
  [u64 BE]  expires_in_secs
  [u32 BE]  renewals
[u8]      has_next
[u64 BE]  snapshot_id  (present only when has_next = 1)
[u32 BE]  offset       (present only when has_next = 1; pass back verbatim as the next request's offset)
```

**Response (status=1, error):**
```
[u8]     1 (status)
[u16 BE] code
[u8]     class
[u8]     effect
[u32 BE] error_len
[bytes]  error_msg
```

Error code 5057 (Invalid List Cursor) covers a cursor that does not match the
selector, family, or broker lifetime it was issued from, or whose scan was
dropped as idle or over a limit; 5003 (Invalid List Pattern) covers a pattern that fails the shared grammar on `LIST`. The related
SUBSCRIBE/UNSUBSCRIBE operations use 5003 for that validation failure.

#### High-level Inventory Observer

Every supported SDK exposes one high-level observer over a Lease selector.
The observer owns the race-sensitive ordering; applications do not compose a
bare `SUBSCRIBE` and `LIST` themselves:

1. Send `SUBSCRIBE` and wait for its acknowledgement before starting `LIST`.
2. Buffer/coalesce every matching `LEASE_NOTIFY` invalidation from that point.
3. Drain one complete `LIST` snapshot for the identical selector.
4. Install the snapshot and report the view ready only if no invalidation,
   reconnect, broker-lifetime change, subscription failure, or delivery
   overflow crossed that LIST pass.
5. Otherwise discard the candidate and repeat a fresh full LIST while the
   view remains not ready.

In steady state, notifications schedule coalesced full-LIST reconciliation;
`QUERY` is insufficient because it cannot rebuild every LIST field. A
disconnect or broker restart invalidates readiness, and the normal reconnect
subscription restore counts as the required new wire subscription only when
it is followed immediately by a fresh complete LIST. Subscription termination
or delivery overflow removes the old registration and triggers a replacement
SUBSCRIBE plus fresh LIST. Transient replacement or LIST failures retry with
bounded exponential backoff and are coalesced so one observer has at most one
active recovery bootstrap.

Each observer also performs a periodic full LIST as a backstop for lost
best-effort notifications. The interval is configurable, positive, and
independently jittered by ±20%. Use:

```text
base_interval = clamp(shortest expected lease TTL / 2, 5 seconds, 60 seconds)
```

The 60-second default applies when the application has no workload-specific
TTL. The TTL/2 term targets two backstop passes during the shortest lease
lifetime; the five-second floor prevents one observer from scheduling more
than 0.2 bounded full scans per second; the 60-second ceiling bounds the normal
missed-notification window. LIST itself separately caps candidates examined,
returned items, encoded bytes, and retained snapshot state, so this formula
does not waive the requirement to narrow selectors whose bounded scan is
rejected.

The installed view remains advisory and may become stale between
reconciliations. Observer output never contains an ownership capability and
cannot extend, release, transfer, or assume another session's lease. Observer
change/update queues must be bounded or coalesced; callers recover current
state by reading the installed view rather than treating updates as a durable
event log.

#### Response Types (Detailed)

**Successful Responses:**

| Response | Meaning | Next Action |
|----------|---------|-----------|
| `Acquired { token }` | Lease granted immediately | Proceed with work; renew before TTL expiry |
| `AlreadyHeld { token }` | Already own this lease (idempotent) | No-op; renew/release as needed |
| `Queued { token }` | Waiting for lease in FIFO queue | Watch for async `Acquired` message from server |
| `AlreadyQueued { token }` | This request duplicates an existing queued acquisition | Terminal result for this request; it does not join the existing waiter |
| `Renewed { token }` | Lease TTL extended; token unchanged | Continue using the same token for future renew/release |
| `Released` | Lease released successfully | Lease available; next waiter (if any) receives async `Acquired` |
| `Status { owner, ttl_secs, pending }` | Lease holder & queue info | Read-only; useful for debugging |
| `ListPage { items, next_cursor }` | One page of matching held leases | Read-only; call again with `next_cursor` if present, else the scan is complete |

**Error Responses:**

| Error | Meaning | Cause | Recovery |
|-------|---------|-------|----------|
| `HeldByOther` | Immediate rejection | `wait_seconds=0` and lease held by other | Retry with `wait_seconds=N` or back off |
| `Timeout` | Wait expired | The lease did not become available within `wait_seconds` | Retry with longer timeout or try different resource |
| `QueueFull` | Too many waiters | >100 pending acquirers on lease | Back off; DoS prevention limit reached |
| `Busy` (5005) | Lease state capacity reached | An acquire would exceed 50,000 held keys or 100,000 pending acquires across the broker | Back off and retry after capacity is freed |
| `NotHeld` (5053) | Not lease owner | Renew of a free lease, or Renew/Release of another holder's lease with a token that is not older than theirs | Stop work under the lease; acquire it again if needed |
| `Fenced` (5051) | Token is out of date | Renew/Release while the lease is held with a newer token, or by the holder itself with a wrong token | Stop work under the lease; acquire it again if needed |
| `Expired` (5052) | Lease expired | Renew after the TTL ran out | Stop work under the lease; acquire it again if needed |
| `RegistrationLimit` (5004) | Too many subscriptions | SUBSCRIBE beyond 1,024 subscriptions, or 128 wildcard subscriptions, for one session | Unsubscribe from something, or use a wildcard selector in place of many exact ones |
| `BadRequest` (5008) | Malformed request | Payload does not decode, or an ACQUIRE, RENEW, RELEASE, or QUERY route is not an exact `lease://{realm}/{area}/{resource}` | Fix the request; no lease state was changed |
| `InvalidPattern` (5003) | Malformed SUBSCRIBE, UNSUBSCRIBE, or LIST selector | Partial wildcard, missing or wrong scheme, wrong depth, empty segment, over 4,096 bytes | Fix the selector; no state was retained and no inventory was scanned |
| `InvalidListCursor` (5057) | LIST cursor rejected | Cursor's selector/family/snapshot doesn't match this call, its scan was dropped, or broker restarted | Start a fresh LIST (omit the cursor) |

#### Queueing Semantics

**FIFO Ordering:**
- When lease unavailable and `wait_seconds > 0`, client enters queue
- Waiters served in strict FIFO order (first-come, first-served)
- No fairness guarantees across multiple attempts or clients

**Wait Timeout:**
- Client-specified `wait_seconds` (1-30) limits how long to wait
- Server counts down; if lease becomes available within timeout → `Acquired` (async)
- If lease still held after timeout → `Timeout` response (async)
- What counts is when the lease became available, not when the server noticed. A
  waiter whose wait ended after the holder's TTL ran out still gets the lease,
  and one whose wait ended before that gets `Timeout`
- A waiter gets exactly one of the two
- Client should NOT assume timeout fires at exactly `wait_seconds`; treat as "approximately" N seconds

**Server Constraints:**
- Max queue depth: 100 pending acquirers per lease (return `QueueFull` to reject)
- Broker-wide limits: 50,000 held lease keys and 100,000 pending acquires (return `Busy`, 5005, to reject)
- Max wait time: 30 seconds per request (server enforces)
- Auto-expiry: Pending waiters discarded after their timeout expires

**Deferred Response Behavior:**
- A contended ACQUIRE returns `Queued` on its original correlation with
  `RESPONSE_FINAL` clear.
- The later grant, timeout, or error uses that same correlation and sets
  `RESPONSE_FINAL`. The client retains the pending request through that frame.
- `AlreadyQueued` is a terminal response for the duplicate correlation. It does
  not join or replace the original waiter.

**Grant on Release/Expiry:**
- When current holder releases or lease expires, next FIFO waiter automatically gets `Acquired` response
- The TTL of the new holder starts at the grant
- A waiter that has disconnected is skipped
- All other waiters remain queued or time out

**Lease Transitions:**
```
                ACQUIRE
                   |
                   v
         ┌─────────────────┐
         |   FREE LEASE    |
         └─────────────────┘
              ^         |
              |         | wait_seconds > 0
              |         v
          RELEASE  ┌──────────┐
           (async) |  QUEUED  |
             ^     └──────────┘
             |          |
           Next  (on expiry or release)
           Waiter|
             returns Acquired (async)
```

#### Usage Scenarios (with Pseudocode)

**Scenario 1: Immediate Acquire**

```python
# Try to acquire with no wait
response = client.lease_acquire(
    route="lease://prod/app/counter",
    owner_id="client-1",
    ttl_secs=60,
    wait_seconds=0  # Explicit: fail immediately if unavailable
)

if response.type == "Acquired":
    token = response.token
    # Proceed with exclusive work
    perform_critical_section()
    
    # Release when done
    client.lease_release(
        route="lease://prod/app/counter",
        owner_id="client-1",
        fencing_token=token
    )
elif response.type == "HeldByOther":
    print(f"Lease held by {response.current_owner}, cannot proceed")
    # Backoff or try alternate path
```

**Scenario 2: Queue-Wait Acquire (Contended Resource)**

```python
# Try to acquire with optional wait
response = client.lease_acquire(
    route="lease://prod/app/counter",
    owner_id="client-1",
    ttl_secs=60,
    wait_seconds=10  # Wait up to 10 seconds
)

if response.type == "Queued":
    print("Lease unavailable; waiting in queue...")
    # Server will send async "Acquired" when lease available
    # OR async "Timeout" if not available within 10 seconds
    
    # Listen for async messages from server
    while True:
        msg = client.receive_async()
        if msg.type == "Acquired":
            token = msg.token
            print("Lease granted!")
            perform_critical_section()
            client.lease_release(...)
            break
        elif msg.type == "Timeout":
            print("Wait timeout; lease still unavailable")
            # Retry with longer timeout or abandon
            break
```

**Scenario 3: Timeout During Wait**

```python
# Acquire with short timeout
response = client.lease_acquire(
    route="lease://prod/app/counter",
    owner_id="client-2",
    ttl_secs=60,
    wait_seconds=2  # Wait max 2 seconds
)

if response.type == "Queued":
    # Wait for async response (timeout or acquire)
    msg = client.receive_async(timeout=3)  # Client-side safety timeout
    
    if msg.type == "Timeout":
        print("Could not acquire within 2 seconds")
        # Abandon attempt or retry with backoff
    elif msg.type == "Acquired":
        # Late grant; proceed
        pass
```

**Scenario 4: Queue Full (Rejection)**

```python
# Many clients contending; queue at capacity
response = client.lease_acquire(
    route="lease://prod/app/counter",
    owner_id="client-99",
    ttl_secs=60,
    wait_seconds=10
)

if response.type == "QueueFull":
    print(f"Too many waiters ({response.pending_count}); rejected")
    # Server gate to prevent cascading waits
    # Backoff exponentially or use alternate strategy
    time.sleep(random_backoff())
    retry_acquire_or_failover()
```

**Scenario 5: Release & Grant Next Waiter**

```python
# Client-1 holds lease; Client-2 is oldest waiter
# Client-1 releases
client.lease_release(
    route="lease://prod/app/counter",
    owner_id="client-1",
    fencing_token=token_from_client_1
)
# Response: Released (immediate)

# Server automatically grants Client-2 (oldest waiter)
# Client-2's async listener receives:
msg = client.receive_async()  # From server
# msg.type == "Acquired"
# msg.token = new_token
# Client-2 can now proceed with work
```

**Scenario 6: Renew While Holding**

```python
# Client has lease; renew before expiry
token = initial_token_from_acquire()

response = client.lease_renew(
    route="lease://prod/app/counter",
    owner_id="client-1",
    fencing_token=token,
    ttl_secs=60
)

if response.type == "Renewed":
    # Token is unchanged by renewal; keep using the same token.
    perform_more_work()
    
    # Later, renew again or release
    client.lease_release(
        route="lease://prod/app/counter",
        owner_id="client-1",
        fencing_token=token
    )
elif response.type in ("Fenced", "Expired", "NotHeld"):
    # 5051, 5052, 5053: the lease is no longer ours.
    print("Lease lost; stopping work")
    # Abort and acquire fresh lease if needed
```

#### Common Patterns & Best Practices

**Idempotent Acquire:**
- Calling ACQUIRE when already holding the lease returns `AlreadyHeld` (safe re-issue)
- Useful for "set desired state" patterns

**Fencing Against Zombies:**
- RENEW and RELEASE require the current `fencing_token`, sent by its holder
- Prevents stale holder (expired but still executing) from affecting current holder
- Token is stable across RENEW; it changes only on a new ACQUIRE (a new ownership epoch)

**Linearizability:**
- Each token change represents a new ownership epoch, not a renewal of the current one
- Holders with newer tokens always supersede older tokens
- Safe for strong consistency coordination

**Queue Monitoring:**
- Use QUERY to inspect `pending_waiters` count
- High count → high contention; consider resource partitioning or load shedding
- Helps detect cascading waits or application logic issues

**Client-Side Timeouts:**
- Pair server-side `wait_seconds` with client-side receive timeout
- Prevents client hang if async message lost/delayed
- Example: `receive_async(timeout_ms=max(wait_seconds+2, 5000))`

#### Semantics

- **Self-Contained Operations**: Every ACQUIRE/RENEW/RELEASE includes full route
- **Mutual Exclusion**: Only one owner holds a lease at a time
- **TTL-based Expiry**: Expired leases automatically released; next waiter (if any) granted
- **Route Partitioned**: Different routes have independent lease state and queues
- **In-Memory**: Lost on broker restart (use for coordination, not durability)
- **FIFO Fairness**: Waiters served in order; no starvation within single lease

##### Fencing Token

**`fencing_token` is server-generated opaque `u64` value:**
- Prevents stale commands from affecting current holder or leaked state
- Clients MUST treat as cookie (no prediction, caching, or reuse)
- Is not a secret and proves nothing by itself. The answers to RENEW and RELEASE
  tell any caller whether its token is older than the current one, so the current
  token can be guessed. The broker accepts it only from the session and
  `owner_id` that hold the lease
- Generated fresh at ACQUIRE time
- Stable across successful RENEW; unchanged for the life of the ownership epoch
- Restart resets the token lineage; tokens are not durable or cluster-wide
- Validated by server on RENEW/RELEASE

##### Losing a Lease

RENEW and RELEASE check the caller against the lease as it is now:

| Lease now | Caller | RENEW | RELEASE |
| --- | --- | --- | --- |
| Free | anyone | `NotHeld` (5053) | `Released` |
| Past its TTL, not yet handed on | anyone | `Expired` (5052) | `Released` |
| Held | its holder, with the current token | `Renewed` | `Released` |
| Held | its holder, with any other token | `Fenced` (5051) | `Fenced` (5051) |
| Held | anyone else, with an older token | `Fenced` (5051) | `Fenced` (5051) |
| Held | anyone else, with the current or a newer token | `NotHeld` (5053) | `NotHeld` (5053) |

- A client that held a lease and gets 5051, 5052, or 5053 from RENEW no longer
  holds it. It MUST stop the work that the lease protects.
- Tokens only grow, so a token older than the current one was overtaken. The
  broker compares the two and keeps no record of former holders. `Fenced` says
  that the token is out of date, not that the caller once held the lease.
- The error message names the current token only to the holder.

**Use Case Example:**
- Client-A acquires lease (token T1), gets delayed
- Lease expires; Client-B acquires lease (token T2)
- Client-A wakes up, tries RELEASE with T1
- Server rejects: token T1 ≠ current T2 → Error `Fenced`
- Client-A knows it lost the lease; Client-B's lease protected

#### Error Codes (5xxx)

- 5050 = ERR_LEASE_HELD (immediate rejection with `wait_seconds=0`)
- 5051 = ERR_INVALID_FENCE (fencing token invalid or out of order)
- 5052 = ERR_LEASE_EXPIRED (lease no longer valid)
- 5053 = ERR_LEASE_NOT_FOUND (the lease is free, or someone else holds it and the token is not older than theirs)
- 5054 = ERR_INVALID_TOKEN (lease token invalid or wrong)
- 5055 = ERR_ACQUIRE_WAIT_EXPIRED (pending acquire timed out)
- 5056 = ERR_WAITERS_LIMIT (retryable; too many pending waiters, or the lease mailbox was full and the request was never accepted)
- 5008 = ERR_BAD_REQUEST (malformed Lease operation request)
- 5001 = ERR_UNAUTHORIZED
- 5003 = ERR_INVALID_PATTERN
- 5004 = ERR_SUBSCRIPTION_LIMIT (the session has too many Lease subscriptions)

#### Acceptance Tests

- acquire succeeds on free lease, returns `Acquired`
- acquire fails on held lease with `wait_seconds=0`, returns `HeldByOther`
- acquire with `wait_seconds>0` returns `Queued`, later receives `Acquired` when available
- acquire with short `wait_seconds` receives `Timeout` if unavailable
- a waiter whose wait outlasted the holder's TTL receives `Acquired`, even if both ended together
- multiple waiters receive `Acquired` in FIFO order as lease released
- renew with valid token extends TTL and returns the unchanged fencing token
- renew by the holder with a wrong token fails with `Fenced`
- renew or release by a former holder, after someone else acquired the lease, fails with `Fenced`
- renew or release with the current token from another session fails with `NotHeld`
- release with valid token releases, grants next waiter
- release with invalid token fails with `Fenced`
- expired lease acquirable by new owner (FIFO waiters bypass expiry)
- query shows holder, TTL, and pending_waiters count
- idempotent acquire (already holding) returns `AlreadyHeld`
- queue-full rejection at 101st concurrent waiter
