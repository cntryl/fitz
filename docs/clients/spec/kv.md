# KV Domain Spec

### KV Domain (Durable Key-Value)

**Purpose:** Transaction-based CRUD, range operations, and scoped namespace deletion.
CRUD and range operations occur within transactions (Begin/Commit/Rollback).
DROP is a standalone operation with its own explicit persistence choice.
BEGIN selects scope and transaction mode only. Every COMMIT explicitly selects
Buffered or Sync. Missing choices, values other than 0/1, and trailing bytes are
rejected. Local Buffered/Sync map to buffered WAL/synced WAL; cloud Buffered/Sync
map to CloudBuffered/CloudStrict.
A success response follows completion of the selected storage commit boundary.

#### Message Types

| Type | Name         |
| ---: | ------------ |
|  100 | BEGIN        |
|  101 | COMMIT       |
|  102 | ROLLBACK     |
|  103 | GET          |
|  104 | PUT          |
|  105 | INSERT       |
|  106 | DELETE       |
|  107 | DELETE_RANGE |
|  108 | SCAN         |
|  109 | SUBSCRIBE    |
|  110 | UNSUBSCRIBE  |
|  111 | NOTIFY       |
|  112 | DROP         |
|  113 | GET_BATCH (Wire 3 capability 3) |

#### GET_BATCH Request (113)

GET_BATCH reads current values for multiple concrete resources in one
RouteFamily. It does not open a client transaction or wait for ReadWrite
resource locks. It does wait for a COMMIT that storage already works on, see
[conflict resolution](#isolation-levels).

```
[u32 BE] count (1..=1,024)
repeat count times:
  [u32 BE] route_len
  [bytes]  concrete route (`kv://{realm}/{area}/{resource}`)
  [u32 BE] key_len
  [bytes]  key
Response (status=0):
  [u8]     0
  [u32 BE] returned
  repeat returned times, in request order:
    [u8]     found (0 or 1)
    [u32 BE] value_len
    [bytes]  value (empty when found=0)
Response (status=1): common KV error envelope
```

The routes must be concrete and belong to the connected session's RouteFamily.
Wildcard routes and malformed requests return `1008 BAD_REQUEST`; if any
route lacks read permission, the entire request fails with `1001 UNAUTHORIZED`.
Authorization is all-or-nothing. Duplicate route/key pairs are returned once
per input item.

The broker reads every item from one read-only snapshot of the family store.
This gives a consistent view across resources for this request. The response
is bounded by `max_message_bytes - 15`. If all entries do not fit, the broker
returns the longest prefix that fits and sets `returned` to that prefix length;
clients may request the remainder separately, which can observe a later
snapshot. If the first value alone cannot fit, the request returns
`1058 ERR_READ_RESPONSE_TOO_LARGE` instead of an empty successful prefix.

Clients may send GET_BATCH only when capability `3` (`kv_get_batch`) is
negotiated. Otherwise they must fall back to transaction-per-resource GETs.

#### DROP Request

```
[u32 BE]  route_len
[bytes]   route (UTF-8)
[u8]      persistence (0=Buffered, 1=Sync)
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

DROP accepts exactly these scope shapes (the `kv://` scheme may be omitted):

| Route | Deleted scope |
| --- | --- |
| `kv://{realm}/*` | All KV resources in the specified realm |
| `kv://{realm}/{area}/*` | All KV resources in the specified area |
| `kv://{realm}/{area}/{resource}` | One KV resource |

The realm and any named area or resource must be concrete. Other wildcard
forms, including `**`, wildcard realms, partial-segment wildcards, and
`{realm}/*/*`, are rejected with 1002 `INVALID_ROUTE`. DROP always acts within the caller's assigned
RouteFamily; the realm remains a separate application-defined namespace.

DROP requires write permission covering the complete selected scope. A grant
for one resource cannot authorize its area's DROP, and an area grant cannot
authorize its realm's DROP. Realm DROP authorization compares the complete
depth-three set `kv://{realm}/*/*`, rather than treating its short wire selector
as an ordinary single-segment wildcard.

The broker atomically deletes committed user rows and matching inventory
metadata in one storage transaction, using prefix range tombstones without
enumerating stored keys. Buffered and Sync select the same local/cloud commit
boundaries as COMMIT. Missing persistence, values other than 0/1, and trailing
payload bytes are rejected with 1008 `BAD_REQUEST`. A success ACK follows the selected commit boundary.
Physical disk-space reclamation occurs later through storage compaction.

DROP coordinates with inventory refreshes only within its RouteFamily, so a
stalled refresh in another family does not block it. Waiting for a refresh and
for storage memory together takes at most half a second. After that the DROP
answers 1005 `ERR_BUSY`, and nothing was deleted. Storage acknowledgement after
submission has its own timeout and can still have an indeterminate outcome.
An indeterminate response does not cancel an admitted DROP: it may apply later.
The broker refuses writers in the selected scope until it knows the outcome, as
described under [write transactions](#isolation-levels), and fences stale
inventory writes against delayed DROP application.

An overlapping active read-write transaction causes `ERR_ISOLATION_CONFLICT`
(1053), including one owned by the DROP caller. DROP leaves that transaction
and the committed data intact. The client must finish or roll back the
transaction before retrying; normal idle-expiry and disconnect cleanup also
release transactions. DROP itself does not expire overlapping writers.
Read-only transactions do not block DROP and retain their existing snapshot.
New transactions observe the deletion after DROP succeeds. Dropping an empty
scope succeeds, and subsequent writes can recreate resources in that scope.

Subscriptions remain registered. DROP returns its operation ACK without
enumerating resources or sending per-resource NOTIFY frames; clients that
issue DROP must explicitly reconcile their cached resource state. This is an
additive broker message: existing message payloads and client operations are
unchanged, and SDK support may be added independently.

#### BEGIN Request

```
[u32 BE]  route_len
[bytes]   route (UTF-8, e.g., "kv://realm/area/resource")
[u8]      mode (0=ReadOnly, 1=ReadWrite)
Response (success):
  [u8]     0 (status: success)
  [u64 BE] tx_id
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

The broker authorizes BEGIN by its mode, so it decodes the whole payload before
dispatch. A BEGIN that cannot be decoded (truncated fields, an invalid route,
mode, or bytes after `mode`) closes the connection with an
`authorization parse failed` reason instead of receiving an error response.
Clients MUST NOT retry the same malformed frame.

#### PUT Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
[u32 BE]  key_len
[bytes]   key
[u32 BE]  value_len
[bytes]   value
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### GET Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
[u32 BE]  key_len
[bytes]   key
Response (success):
  [u8]     0 (status: success)
  [u8]     found (0=not_found, 1=found)
  [u32 BE] value_len (present only if found=1)
  [bytes]  value (present only if found=1)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### INSERT Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
[u32 BE]  key_len
[bytes]   key
[u32 BE]  value_len
[bytes]   value
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### DELETE Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
[u32 BE]  key_len
[bytes]   key
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### DELETE_RANGE Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
[u32 BE]  start_key_len
[bytes]   start_key
[u32 BE]  end_key_len
[bytes]   end_key
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### SCAN Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
[u8]      has_start (0 or 1)
[u32 BE]  start_key_len (if present)
[bytes]   start_key
[u8]      has_end (0 or 1)
[u32 BE]  end_key_len (if present)
[bytes]   end_key
[u8]      has_limit (0 or 1)
[u32 BE]  limit (if present)
[u8]      options (bit 0 reverse, bit 1 start_exclusive; other bits MUST be 0)
Response (success):
  [u8]     0 (status: success)
  [u32 BE] item_count
  [repeat]
    [u32 BE] key_len
    [bytes]  key
    [u32 BE] value_len
    [bytes]  value
  [u8]     has_more (0 or 1)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### COMMIT Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
[u8]      persistence (0=Buffered, 1=Sync; required; other values invalid)
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### SUBSCRIBE Request

```
[u32 BE]  route_pattern_len
[bytes]   route_pattern
Response (success):
  [u8]     0 (status: success)
  [u64 BE] subscription_id
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

`route_pattern` MAY be an exact resource route like
`kv://realm/area/resource` or a wildcard pattern like `kv://realm/area/*`,
`kv://realm/**`, or `kv://*/area/resource`. The scheme must be `kv://`,
segments must be non-empty, wildcards must be whole `*` or `**` segments, and
the pattern must be capable of matching a concrete three-segment KV route.
Invalid SUBSCRIBE or UNSUBSCRIBE input returns 1003.

Registrations are session-scoped and isolated by `RouteFamily`. Overlapping
registrations remain independent and exact registrations have no precedence. A
session may retain at most 1,024 registrations total and 128 wildcard
registrations. Duplicate `(session, original registration string)` requests are
idempotent and checked before either limit. Overflow returns 1004.

#### UNSUBSCRIBE Request

```
[u32 BE]  route_pattern_len
[bytes]   route_pattern
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### NOTIFY Delivery

```
[u64 BE]  subscription_id
[u32 BE]  route_len
[bytes]   route
[u64 BE]  mutation_count
```

`NOTIFY` is server-to-client only. The broker emits it after a successful
`COMMIT` of a transaction with at least one accepted PUT, INSERT, DELETE or
DELETE_RANGE, and after an operator KV snapshot restore replaces a watched
resource. `mutation_count` counts those operations, not the changed keys. A
DELETE of a missing key or a DELETE_RANGE that matches nothing counts too, so a
NOTIFY can follow a commit that left every value as it was. `route` is always
the exact concrete resource route, even when the registration was a wildcard
pattern.

#### ROLLBACK Request

```
[u64 BE]  tx_id
[u32 BE]  route_len
[bytes]   route
Response (success):
  [u8]     0 (status: success)
Response (error):
  [u8]     1 (status: error)
  [u16 BE] code
  [u8]     class
  [u8]     effect
  [u32 BE] error_len
  [bytes]  error_msg
```

#### Semantics

- **Self-Contained Operations**: Every request includes the full route; no implicit state beyond tx_id
- **Persistence**: All committed data survives broker restart
- **Client Convenience**: Clients MAY track route internally per tx_id for ergonomics, but MUST send route with every operation on the wire

##### Isolation Levels

**ReadOnly (mode=0):**

- Multiple ReadOnly transactions MAY run concurrently on same resource
- Reads see committed state at BEGIN time (snapshot isolation)
- Cannot see uncommitted writes from active ReadWrite transactions
- Cannot perform writes (PUT/INSERT/DELETE fail with ERR_WRITE_IN_READONLY)

**ReadWrite (mode=1):**

- Exclusive lock on resource (realm+area+resource tuple)
- Only one ReadWrite transaction active per resource at a time
- Serializable isolation (all-or-nothing commit)

**Conflict Resolution:** BEGIN never waits for another transaction.

- A ReadWrite BEGIN while another ReadWrite transaction is active on the
  resource, also one of the same session, answers 1053
  `ERR_ISOLATION_CONFLICT`.
- A ReadWrite BEGIN answers 1005 `ERR_BUSY` while the outcome of an earlier
  COMMIT or DROP on the resource is still unknown. That write may yet be
  applied, and a transaction that began before it would overwrite it unseen.
  The resource accepts writers again as soon as storage has either applied or
  rejected the write. Reads are not refused, but may not show it yet. While very
  many outcomes are unknown, the answer can also concern another resource.
- A ReadOnly BEGIN always succeeds next to a ReadWrite transaction, and reads
  the data committed before it began.
- Once storage works on a COMMIT, the transaction is no longer active for these
  rules. A BEGIN, GET_BATCH or DROP that touches the resource waits until that
  COMMIT has ended, and then sees its result. Requests for other resources, and
  those of transactions that are already open, do not wait for a Sync COMMIT on
  cloud storage, so their answers can arrive first.

##### Idle Transactions

The broker rolls back a transaction, ReadOnly or ReadWrite, whose client has
sent no request for it during the idle limit. The [periodic sweep](../../operations/resource-limits.md#open-kv-transactions)
can take several passes to release a backlog of idle transactions.
The limit is 20 seconds unless
the operator sets `FITZ_KV_IDLE_TRANSACTION_TTL_SECS`. Other requests of the
same session do not keep a transaction open. Every later request with that
`tx_id` answers 1050 `ERR_TRANSACTION_NOT_FOUND`, and the client must repeat
the whole transaction.

Time that a request spends waiting inside the broker is not idle time. The
limit is measured from the broker's last answer for the transaction to the
arrival of the client's next request.

##### COMMIT After a Refused Write

Without a write count, send COMMIT only after every write of the transaction
was answered with success. COMMIT can otherwise succeed with only the accepted writes.
For example, if the broker answers BUSY to the first of two pipelined PUTs,
a COMMIT can apply just the second one.

With [capability 6](extension-registry.md#commit_write_count), a client can
put the intended number of writes in COMMIT extension field 2 as a big-endian
u64. Count each PUT, INSERT, DELETE and DELETE_RANGE once, including repeated
writes to the same key and deletes that remove nothing. Reads do not count.
Zero is valid, including for a read-only transaction.

The broker counts only successful writes. If the counts differ, COMMIT
answers `1059` (WRITE_COUNT_MISMATCH, NOT_APPLIED) before storage admission.
The transaction stays open under the usual idle limit. Roll it back or resolve
the missing writes before committing. In the two-PUT example, a count of two
prevents the partial commit.

##### Waiting COMMIT

Once COMMIT takes the transaction for storage admission, no later request can
use its `tx_id`. While storage has no memory for the writes, or the route family
has [too many open commits](../../operations/resource-limits.md#open-kv-commits),
the broker keeps the COMMIT waiting for up to 30 seconds. It serves other
requests meanwhile, so their answers can arrive first. The transaction keeps its
lock during that time. Do not rely on a disconnect to take the COMMIT back: it
can still be applied, and the resource then stays locked until it has ended.

A COMMIT answers 1057 `ERR_TRANSACTION_ABORTED` when nothing of it was applied
and nothing will be, for example because storage had no memory in time. Repeat
the whole transaction after a backoff. If the broker stops while a COMMIT waits
and storage does not answer soon, the COMMIT answers 1006, because it may still
be applied.

##### Commit Persistence

Every COMMIT must explicitly include `persistence=0` (Buffered) or
`persistence=1` (Sync). Missing, unknown, or trailing values are rejected.
BEGIN has no persistence selector.

**Sync (`persistence=1`):**

- Local storage waits for the WAL fsync before returning.
- Cloud storage waits for the CloudStrict acknowledgement before returning.
- The configured storage layer determines the resulting recovery guarantees.

**Buffered (`persistence=0`):**

- Local storage uses a buffered WAL commit; cloud storage uses CloudBuffered.
- Background persistence can reduce latency, but recent commits may be lost
  on a crash. A configured flush interval does not bound that loss window.

##### SCAN Semantics

**`options` byte.** Bit 0 is `reverse`, bit 1 is `start_exclusive`; a set
reserved bit answers 1008 `BAD_REQUEST`.

**`start_exclusive` (bit 1):**

- clear: `start_key` is inclusive, as described below
- set: the scan begins strictly after `start_key` in the selected direction.
  Required for continuation; see the pagination rules below

**`reverse` (bit 0):**

- `reverse=0` (forward): Scan keys in ascending lexicographic order
  - Includes keys where `start_key <= key < end_key`
  - An omitted `start_key` or `end_key` leaves that side unbounded
- `reverse=1` (backward): Scan keys in descending lexicographic order
  - Includes keys where `end_key < key <= start_key`
  - An omitted `start_key` starts at the last key; an omitted `end_key` leaves
    the lower side unbounded
- Equal bounds, or bounds inverted for the selected direction, return an empty
  successful result
- `limit` applies regardless of direction and bounds a page from above. The
  broker bounds every page by two further limits: at most 1024 items, and at
  most what fits in one response message under `max_message_bytes` (a page of
  large values reaches the byte bound well before the item cap). A page ends
  at whichever limit is reached first.
- **An omitted `limit` therefore does not mean unlimited.** It means "as much as
  fits in one page". A scan of 300 keys with 1 KiB values returns a partial page
  with `has_more=1` even though no limit was supplied.
- `has_more=1` means at least one additional matching key exists beyond the
  returned page. Clients MUST honour it whether or not they supplied a `limit`;
  treating an omitted limit as complete silently leaves data unread.
- To continue, re-issue the scan with `start_key` set to the last key returned
  by the previous page, `start_exclusive=1`, and the same `reverse` value and
  opposite bound. Repeat until `has_more=0`.
- A SCAN answers 1058 `ERR_READ_RESPONSE_TOO_LARGE` when its first pair alone
  does not fit in one response message, or when more pairs follow and the key
  is too long to be sent back in the next request. PUT and INSERT are bounded
  by the same message size, so this needs a key about as long as a whole
  message, or a message limit that was lowered after the pair was stored.
- Resuming with an inclusive `start_key` does not terminate: a page bounded
  by the byte budget can hold a single pair, and the next request then returns
  that same pair forever, so later keys are never reached. Always resume with
  `start_exclusive` set.

#### Usage Example

**Recommended User-Facing API (see [Recommended Client API Design](overview.md)):**

```python
# Connect with JWT
client = FitzClient.connect_tcp("127.0.0.1:4091", jwt_token)

# Begin transaction - returns Transaction object
# Route is full URI: kv://realm/area/resource
tx = client.kv_begin("kv://prod/app/users", TxMode.ReadWrite)

# Transaction methods focus on data, hide route repetition
tx.put(b"user:123", b"alice")
value = tx.get(b"user:123")
tx.commit(CommitPersistence.Sync)

# Context manager pattern (Python)
with client.kv_begin("kv://prod/app/users", TxMode.ReadWrite) as tx:
    tx.put(b"key", b"value")
    tx.commit(CommitPersistence.Sync)  # Unfinished work rolls back on __exit__
```

**Wire Protocol (what actually happens under the hood):**

Every transaction operation sends **both tx_id AND route** on the wire:

- `PUT`: `[tx_id][route_len][route][key_len][key][value_len][value]`
- `GET`: `[tx_id][route_len][route][key_len][key]`
- `COMMIT`: `[tx_id][route_len][route]`

The Transaction object stores the route internally and includes it in every wire
message, making each request fully addressable on the wire while the broker
still maintains live session-scoped transaction state keyed by `tx_id`.

#### Error Codes (1xxx)

- 1050 = ERR_TRANSACTION_NOT_FOUND
- 1051 = ERR_INVALID_MODE
- 1052 = ERR_KEY_NOT_FOUND
- 1053 = ERR_ISOLATION_CONFLICT
- 1054 = ERR_WRITE_IN_READONLY
- 1055 = ERR_KEY_EXISTS (INSERT on existing key)
- 1002 = ERR_INVALID_ROUTE
- 1008 = ERR_BAD_REQUEST
- 1056 = ERR_REALM_MISMATCH
- 1006 = ERR_BACKEND_ERROR
- 1057 = ERR_TRANSACTION_ABORTED (COMMIT applied nothing; repeat the transaction)
- 1001 = ERR_UNAUTHORIZED
- 1003 = ERR_INVALID_SUBSCRIPTION_PATTERN
- 1004 = ERR_SUBSCRIPTION_LIMIT
- 1005 = ERR_BUSY (retryable)
- 1007 = ERR_TIMEOUT (accepted, outcome indeterminate)
- 1058 = ERR_READ_RESPONSE_TOO_LARGE
- 1059 = ERR_WRITE_COUNT_MISMATCH (the transaction stays open)

`ERR_BAD_REQUEST` answers a malformed body, such as one with trailing bytes, an unknown persistence value, or a reserved SCAN option bit. A malformed [BEGIN](#begin-request) receives no error code, whatever is wrong with it: the broker closes the connection.

`ERR_BUSY` means that the broker cannot take the request yet: the domain mailbox is full, storage has no memory for a DROP, or an earlier write to the resource is not settled. Nothing applied, so re-sending after a backoff is safe. `ERR_BACKEND_ERROR` (1006) and `ERR_TIMEOUT` (1007) both have an indeterminate effect: retry only when the operation is idempotent or after verifying its outcome. A timeout preserves the deadline failure class; it does not prove that a write was not applied.

#### Acceptance Tests

- begin/put/commit cycle
- begin/get on non-existent key
- ReadOnly mode rejects put
- two transactions on same resource conflict
- rollback discards all changes
- scan returns lexicographically ordered pairs
