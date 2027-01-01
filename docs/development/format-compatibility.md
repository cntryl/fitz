# Format Compatibility

This page defines compatibility expectations for serialized data, protocol payloads, and storage formats.

## Wire format 3

Fitz 0.4.0 and 0.5.0 both accept Wire 3. The 0.5.0 broker adds optional
KV DROP and Stream DROP requests. Existing clients keep their negotiated
capabilities and use the same request and response encodings.

Deployments crossing from Wire 1 or Wire 2 must upgrade or roll back the
broker and SDKs together. For an upgrade within Wire 3, review the storage
rollback boundary in the [0.5.0 migration guide](../operations/migration-guide.md#040-to-050).

Wire 3 retains the fixed header, message IDs, correlation semantics, and
existing core payload layouts. Flag bit 2 introduces a bounded extension
envelope. Capability IDs are listed in extensible CONNECT and HELLO, and the
active set is the peers' intersection. Unknown fields are skipped only after
bounds validation. See the [Wire 3 design](wire-format-3-design.md),
[wire specification](../clients/spec/wire-routing-3.md), and
[migration guide](../operations/migration-guide-older.md#wire-3-coordinated-cutover).
For a wire-generation cutover, qualify all five SDKs, shared conformance,
exact-candidate performance, and rollback.

## Stored trace contexts

A Queue message or Stream event that was sent with a `trace_context` has one
additional row. No existing row changed, and a record without a trace context
has no such row.

| Domain | Key | Value |
|---|---|---|
| Queue | Marker `0x05`, then the message ID, like the header (`0x03`) and body (`0x04`) | `[u8 version = 1][u64 LE first_enqueued_at_ms][trace_context]` |
| Stream | Kind `0x1B`, then area, resource and resource offset, like the resource discriminator | `[u8 version = 1][u64 LE created_at_ms][trace_context]` |

`trace_context` is the unaltered field value. The time must equal that of the
message or event; otherwise the row belongs to an earlier one with the same ID
or offset and is ignored. A row that is missing, has another version, or cannot
be read means that the record has no trace context. It is never an error. The row
is written, deleted and expired together with its record.

Fitz 0.5.4 ignores both kinds of rows, at startup as well, so rolling back needs
no conversion. A new field in the Queue header or in the Stream pages would not
allow that, because 0.5.4 rejects a header or page version that it does not know.

## KV inventory estimates

The estimate row of a KV resource keeps its version and length. Its second byte
was 0 for an incomplete estimate and 1 for a complete one. It can now also be 2:
the count stopped after 10,000 rows, and counting again cannot improve it until
the resource changes. Rolling back needs no conversion. An older broker reads 2
as complete and shows 10,000 rows for the resource until the next write to it.

## Released wire format 2 (0.3.0; historical contract)

Fitz 0.3.0 uses the fixed 15-byte header, structured CONNECT answered by
HELLO or CONNECT_REJECTED, request correlation, and the common
`[1][u16 code][u8 class][u8 effect][string message]` error envelope. The
configured `max_message_bytes` includes the header. HELLO advertises the
connection-wide admission limit, which includes deferred replies and pending
RPC calls until their terminal response. BUSY always means NOT_APPLIED.

Wire 1 and wire 2 cannot share a connection or a rolling mixed-version fleet.
Stage compatible SDK artifacts, drain and stop old consumers, then switch the
broker and consumers together. Rollback restores both sides together. See the
[migration guide](../operations/migration-guide-older.md) for the flag-day sequence.

RPC cancellation and budget fields are base layouts; no capability bit gates
their presence. Schedule LIST 702 is cursor-based; 707 is retired. KV SCAN
ends in an options byte. The following wire-1 sections are historical and do
not apply to 0.3.0 or its 1.0.0 format candidate.

The historical Wire 2 contract is unchanged, but the 0.3.1 broker source
implements Wire 3 instead; it cannot serve Wire 2 clients.

## Historical wire 1: Stream error envelope generation 2

Stream BEGIN, APPEND, COMMIT, ROLLBACK, LAST, GET_METADATA, SUBSCRIBE, and
UNSUBSCRIBE errors now use `[u8 2][u32 BE domain_code][u32 BE message_length][UTF-8 message]`.
READ retains its coded status-1 envelope. Success and notification layouts and
persisted data are unchanged by this error-envelope change.

Deploy updated .NET, TypeScript, Go, Python, and Rust SDKs before the broker.
Updated clients decode both generations; legacy non-READ status-1 errors have
no structured code. Old SDKs cannot decode generation 2, so the broker upgrade
must wait until all consumers have migrated. Roll back the broker first while
keeping the dual-generation clients. No capability negotiation was performed for
this change; see "Frame-level request correlation" below for the negotiation
mechanism introduced afterwards.

Concurrency conflicts carry `2001`; unclassified backend errors carry `2012`.
Preserve unknown codes and original exceptions. Never classify message wording
or automatically retry a failed append/commit. Applications own command retries.
The release checklist must record exact broker and SDK versions and requalify
Portia's stale-append and pending-batch assertions before release.

## Historical wire 1: Frame-level request correlation

Adds control message types `CORRELATE` (2, client→server), `CORRELATED` (3,
server→client), and `SERVER_HELLO` (4, server→client). No existing domain
payload changes.

**Deploy the broker first — the opposite of the stream error-envelope change
above.** The broker emits `CORRELATED` if and only if the request carried
`CORRELATE`, so a client that never sends one sees a byte-identical stream; a
golden-trace test pins that. `SERVER_HELLO` is pushed unsolicited to every
session, which is safe because all five SDKs drop inbound frames of unknown
message type. Clients may then roll in any order, and a new client against an
old broker never receives the advertisement and stays uncorrelated.

Rolling the broker back is safe at any point: correlated clients stop receiving
`SERVER_HELLO` on reconnect and fall back to one in-flight request per message
type. No persisted data is affected.

Unlike the generation-2 error envelope, this is not a clean break — both
generations coexist indefinitely by design, because the uncorrelated path is
also the legacy-broker path and clients keep it permanently.

`SESSION_METADATA` (5) is a capability-gated client-to-server control message.
Clients send it only after `SERVER_HELLO` advertises `CAP_SESSION_METADATA`, so
new clients do not send an unknown message to older brokers. Its addition does
not change CONNECT or any existing payload, and the optional active-session
`service_name` field is omitted when no name is reported.

## Compatibility Rules

1. Backward-incompatible wire changes require explicit release notes and migration guidance.
2. Storage format changes require documented upgrade or rewrite path.
3. Message-type range assignments remain stable once released.

## Historical wire 1: RPC cancellation and remaining budgets

Negotiated worker correlation UUIDs are opaque per-dispatch invocation IDs.
The broker translates them back to the caller's correlation UUID for responses.
Workers must echo the delivered UUID in responses and cleanup ACKs; cancellation
signals use that same worker UUID. Legacy workers retain the caller UUID.

`CAP_RPC_CANCELLATION` (`1 << 3`) negotiates optional RPC registration and
remaining-budget extensions plus lifecycle messages 304 and 305. Deploy the
broker first, then supporting SDKs in any order. New SDKs against an old broker
retain original registration/request payloads and report remote cancellation
as unsupported. The new broker sends original request payloads to workers
that did not opt into the registration extension. Existing response framing
and persisted formats are unchanged.

Rollback the broker and reconnect clients to renegotiate capabilities; sessions
and live RPC calls are ephemeral. Rollback cannot undo dispatched side effects
or recover those calls. See [RPC deadlines and cancellation](rpc-cancellation-lifecycle.md)
for byte layouts, authorization, actor-order races, cleanup acknowledgments,
and limits. Golden protocol tests pin unchanged legacy request/response bytes.

## Routed Queue reserve and Stream read payloads

Queue RESERVE preserves the established route-less item encoding for concrete
requests. The new wildcard request form returns routed items, each beginning
with its matched concrete route; clients choose the response decoder from the
selector they sent. Stream READ is an intentional clean wire break: every read
item now begins with its matched concrete route, so Stream clients must upgrade
with the broker and there is no negotiation shim. That routed-item generation
remains the compatibility baseline: resource-, area-, and realm-scoped READ
responses retain their established record and cursor layouts, and LAST retains
its established record layout. The newly introduced global selector family
uses a selector-specific extended READ layout that adds `global_offset`, the
cursor integrity token, and the captured watermark. The last page of a read
leaves the last two out, which their flag bytes say. Clients select that decoder
only after sending a global-scope selector; the broker does not insert those
fields into existing READ or LAST responses.

Stream compact area, compact realm, and compressed compact realm pages also use
new required-route formats (`0xE5`, `0xB3`, and `0xE9`). The broker does not read
the older route-less page markers (`0xE4`, `0xB2`, and `0xE8`). The
promotion-frontier layout generation marker advances to D4 (`[0, 0xD4, 2]`).
All ordered planes use immutable fragments split at 64-offset boundaries;
exact-resource appends no longer rewrite a mutable tail page.
Activation rejects the D3 marker immediately with export/replay-or-reset
guidance; it does not scan, hydrate, decode, or migrate D3 pages. Before
upgrading a broker with existing
Stream data, operators must export/replay the source events into a fresh store
or intentionally clear and rebuild persisted Stream state. Rollback requires
restoring the pre-upgrade store snapshot together with the old broker.

The first successful [Stream DROP](../clients/spec/stream-drop.md) advances that
family's marker from D4 to D5 (`[0, 0xD5, 2]`). This broker accepts both markers;
older D4 brokers reject D5 because they cannot honor its deletion cutoffs.
Rollback after DROP requires restoring the pre-DROP store with the older broker.
Reclamation progress accepts the original 16-byte row and a 24-byte extension
that persists a pending rescan without restarting an active sweep.
A family-local eight-byte DROP revision commits with the deletion and lets
observability detect its application even when no payload sweep is needed.

## Schedule delivery modes

Schedule CREATE and CREATE_BATCH now require a delivery-mode byte after the cron
string (`0` = `broadcast`, `1` = `single`), and LIST returns the byte in the
same position. This is a clean client wire break; older CREATE payloads are
rejected and there is no negotiation shim. New writes use versioned rows that
persist the mode.

## Midge 0.12.1

`cntryl-midge` 0.12.1 creates and opens only database FORMAT 12 with SST V12.
It refuses earlier formats and leaves them unchanged. Upgrade and rollback
between 0.11.x and 0.12.1 databases are unsupported. The encoding of Fitz rows
does not change. See the
[migration guide](../operations/migration-guide.md#midge-0121-needs-new-storage-breaking).

Fitz builds against a commit of Midge `main` after 0.12.1 until 0.12.2 is
released. That commit also uses FORMAT 12.

## Midge 0.11.4

The update from `cntryl-midge` 0.11.3 to 0.11.4 keeps database FORMAT 9 and the
existing Fitz row encodings. It requires no data conversion. The write-ahead log
catalog of a cloud database that was salvaged can gain the field `set_aside`,
which 0.11.3 refuses to read. See the [migration
guide](../operations/migration-guide.md#midge-0113-to-0114) for the rollback.

## Midge 0.11.2

The update from `cntryl-midge` 0.11.0 to 0.11.2 keeps database FORMAT 9
and the existing Fitz row encodings. It requires no data conversion.
During manifest replay, Midge can now recognize an unwritten page in the
final interrupted journal append and retain the verified history before it.
Damage followed by evidence of a later durable append still fails recovery.
Fitz continues to use the same commit policies for each domain.

## Midge 0.5 storage formats

The `cntryl-midge` 0.5.0 release introduced database
FORMAT 9, SST V5, and cloud metadata layout v2 with lease v4 and initialization
sentinel v3. Cloud WAL publication catalog v3 and segment v2 are unchanged, but
FORMAT 8 and the previous cloud metadata cannot be opened in place. Move the
required logical application data to a fresh database or cloud prefix. Rollback
requires the preserved old store and matching broker; writes after cutover need
separate reconciliation. The dependency update itself does not change Fitz row
encodings, but the separate domain-format changes on this page still apply.
See the [migration guide](../operations/migration-guide-older.md#midge-050).

Fitz 0.3.1 embeds `cntryl-midge` 0.5.2. Midge 0.5.2 retains the 0.5.0 and
0.5.1 persisted formats: database FORMAT 9, SST V5, cloud metadata layout v2,
lease v4, initialization sentinel v3, cloud WAL publication catalog v3, and
segment v2. Midge 0.5.1 and 0.5.2 read each other's SSTs without conversion.
This does not make FORMAT 8 or the earlier cloud metadata layout compatible.
For rollback, preserve the verified pre-upgrade store or prefix and qualify the
target engine against candidate-written data before switching binaries.

## Midge 0.4 storage formats

The preceding Fitz release embeds `cntryl-midge` 0.4.1: database FORMAT 8,
SST V4, cloud WAL catalog v3, and cloud lease metadata version 3. FORMAT 1–7 and
older cloud catalogs are rejected with no in-place migration. Fitz row encodings
are unchanged, but existing stores require logical export with the previous
broker and import into a fresh store. Rollback uses the preserved original store
and previous broker. These formats are unchanged from Midge 0.4.0. See the
[migration guide](../operations/migration-guide-older.md#midge-041).

## Midge 0.3 cloud storage metadata

The previous Midge 0.3 development dependency (git rev `d5bcb607`) used the following formats. For
provider-backed cloud storage it commits immutable `FORMAT`, manifest, journal, and intent generations under
`metadata/generations/`, fenced by a version 2 lease descriptor and a version 2
DDL registry. It rejects the legacy lease and mutable metadata written by Midge
0.2.0, so an existing cloud prefix cannot be opened in place. This is a
breaking storage change for `FITZ_STORAGE_MODE=cloud` only; the local format
(FORMAT 4, SST V4) and all Fitz row encodings are unchanged.

Upgrade requires a logical export with the old broker and import into a new
empty prefix, or a fresh prefix rebuilt from the operator's source of truth.
Rollback returns to the preserved original prefix with the previous broker.
See [../operations/migration-guide-older.md](../operations/migration-guide-older.md).

The Midge 0.3.1 to 0.3.2 and 0.3.2 to 0.3.3 dependency updates preserve these
formats and all Fitz row encodings. Cloud reads now fail with
`MidgeError::Fenced` after lease loss; this changes authority enforcement, not persisted representation.

## Single-generation storage formats

Domain stores read their documented current row encodings. Obsolete
prior-generation readers have been removed, so a store written by an
earlier broker is not upgraded, migrated, or detected — it is simply not
readable. Upgrading in place requires starting from a fresh storage path.

- **Queue records**: messages use split headers plus a separate body row.
  Headers without retention remain `0x02` (79 bytes), byte-for-byte unchanged.
  A TTL header is `0x03` (95 bytes): the existing fields retain their offsets,
  followed by the original publish expiry and current effective retention
  expiry, each a little-endian `u64` epoch-millisecond value (zero means absent).
  Readers accept both split-header forms. The former embedded-header encoding and
  the separate legacy message-key family (`0x05`) are gone, along with their
  recovery scan. The queue meta row holds a single little-endian `u64`
  reserved-id value; the wider 57-byte meta encoding is no longer read.
  Header/body and individual delayed/DLQ index rows receive Midge native TTL.
  A delayed/DLQ index value is empty without retention, or an eight-byte
  little-endian absolute effective deadline, allowing recovery to schedule
  expiry without hydrating every header. Index rebuilds preserve the deadline
  and remaining native TTL.
  Shared ready ranges and global metadata never receive a per-message TTL.
  Queue checks absolute deadlines before using cached records; rewrites pass
  the remaining lifetime rounded up to seconds. Midge expiry makes data
  unavailable independently of a warm actor; physical reclamation follows
  Midge compaction. Stale shared index entries are reconciled lazily and warm
  expiry bookkeeping runs in bounded batches. A missing authoritative header
  is discarded instead of recreating a phantom DLQ record.
- **Queue index meta**: only version `0x02` is accepted. Version `0x01` rows no
  longer decode to a recoverable state.
- **Schedule definitions**: only the metadata-plus-body row pair is read
  (definition `V3`, body `V2`, pending-fire `V3`). Inline definition rows and
  the `sched:m` / `sched:idx:` key families are neither read nor rejected —
  they are ignored, so schedules stored that way are lost.
- **Schedule fire times**: the row format is unchanged. Older brokers could
  store a time a few milliseconds off its minute. Startup moves such a time onto
  the minute, and older brokers can read the result.
- **Schedule due index**: due rows (row marker `0x03`) are no longer read or
  written. Startup deletes the ones an older broker left. The other Schedule
  rows are unchanged, and older brokers rebuild due rows from the definitions
  when they start.
- **Stream layout**: `promotion-frontier` is the only layout. The
  `legacy-covering` layout and the `0xD1` generation marker are no longer
  recognized.

Rollback requires restoring the pre-upgrade store snapshot together with the
old broker.

## Change Categories

- Additive: generally safe with version negotiation or default handling.
- Behavioral: requires explicit release note and client guidance.
- Breaking: requires migration procedure and rollback plan.

## Required Artifacts For Breaking Changes

1. Updated [../operations/migration-guide.md](../operations/migration-guide.md)
2. Updated [release-policy.md](release-policy.md)
3. Updated [../operations/release-checklist.md](../operations/release-checklist.md)
