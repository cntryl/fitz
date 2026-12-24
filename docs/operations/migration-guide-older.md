# Migration Guide for Older Releases

This guide covers upgrades to Fitz 0.4.0 and earlier. For later releases, see the
[migration guide](migration-guide.md).

## Wire 3 coordinated cutover

Wire 3 is the planned final wire compatibility cutover. Issue #508 records the
deployed SDK cohort as Fitz 0.1.0 / Wire 1; Wire 2 was released later but has
not become that deployed baseline. Wire 3 retains the fixed header, message
IDs, correlation behavior, and existing domain core payloads, and adds the
extensible payload envelope. It has no Wire 1 or Wire 2 fallback codec.

**Cut over as one coordinated release.** Build and qualify the broker plus
Rust, .NET, TypeScript, Go, and Python SDKs against the shared Wire 3 vectors
and full conformance suite. Record their exact immutable versions, validate
the full performance acceptance, and schedule a bounded maintenance
replacement. Do not connect a Wire 1 or Wire 2 client to the Wire 3 broker, or
operate a mixed-generation fleet. Unsupported CONNECT ranges receive
`VERSION_MISMATCH` (0050) in `CONNECT_REJECTED` before close.

**Rollback the broker and all five SDK lines together.** Disconnect ends the
ephemeral session, so clients reauthenticate and rebuild subscriptions and
worker registrations. This wire migration does not authorize a storage format
change; review any stored-data migration separately and restore the matching
broker and data snapshot when rolling back a storage change.

See the [Wire 3 client contract](../clients/spec/wire-routing-3.md),
[format compatibility ledger](../development/format-compatibility.md),
[release policy](../development/release-policy.md), and
[release checklist](release-checklist.md).

## 0.4.0: coordinated Wire 3 broker and SDK cutover

The Fitz 0.4.0 source accepts only Wire 3 and cannot serve Wire 1 or Wire 2
clients. Use the coordinated [Wire 3 cutover](#wire-3-coordinated-cutover),
including exact broker-and-SDK qualification and paired rollback. The package
version alone does not certify a compatible release set.

It does not add a Fitz domain-data format change. It updates the embedded
Midge engine from 0.5.0 to 0.5.2; Midge 0.5.2 retains the 0.5.0 and 0.5.1
persisted formats. The existing Midge 0.5 migration from FORMAT 8 or earlier
cloud metadata still applies.

Before upgrading, preserve a verified copy of the database or cloud prefix.
For rollback, restore that copy with the matching broker unless the exact
target engine has been qualified against data written by the candidate. See
[Midge 0.5 storage formats](../development/format-compatibility.md#midge-05-storage-formats).

## 0.3.0: wire format 2 (breaking, flag day)

Fitz 0.3.0 speaks only wire format 2. There is no negotiation with wire format
1 clients: a 0.3.0 broker
cannot serve a 0.2.x SDK, and a 0.2.x broker cannot serve a 2.0 SDK. The
client-facing contract is in `docs/clients/`, and the code table is
[error-codes.md](../clients/spec/error-codes.md).

What every client sees change:

- One fixed 15-byte message header with a mandatory `u64` correlation and a
  `u32` length. TLV records, `CORRELATE`, `CORRELATED`, `SERVER_HELLO`, and
  `SESSION_METADATA` are gone; the 64 KiB value cap is gone.
- `CONNECT` is structured and is always answered by `HELLO` or
  `CONNECT_REJECTED`. `GOAWAY` announces a planned drain with its grace.
- Every error is `[1][u16 code][u8 class][u8 effect][string message]`, and
  every code is renumbered: shared slots `x001`..`x010` per domain, domain
  codes from `x050`. The old-to-new mapping is in `error-codes.md`.
- Per-verb layout changes: Schedule `LIST` takes the cursor form (`LIST_V2`
  retired), KV SCAN ends with an options byte, RPC registrations end with a
  flags byte and requests with a budget presence byte, Notice `PUBLISH`
  honors `ACK_REQUESTED`.

**Upgrade order.** Publish and qualify the 2.0 line of every supported SDK
(.NET, TypeScript, Go, Python, Rust) before cutover. Drain and stop the old
broker and consumers, then activate the 0.3.0 broker and 2.0 consumers together.
Mixed versions are prohibited: neither SDK line can connect to the other
broker generation. Consumers reconnect to the new broker using their 2.0 SDK.

**Rollback.** Roll back the broker and the SDKs together; the same
prohibition applies in reverse. The wire change touches no persisted data.
Storage changes that ship in the same release carry their own migration notes.

**Configuration.** `FITZ_MAX_MESSAGE_BYTES` (default 1 MiB) is now the one
message limit: the transport frame bound, the outbound framing bound, and the
`max_message_bytes` every client reads from `HELLO`. It includes the 15-byte
header; the supported range is 524,288 to 4,294,967,295 bytes. Stream APPEND
accepts at most 400 KiB (409,600 bytes) of body plus metadata, increased from
61,247 bytes. The 512 KiB message minimum reserves space to replay that event
with the largest valid route and response metadata. Update SDK event-size
validation accordingly. Stream READ pagination uses the configured message
budget. These size changes do not change the persisted event encoding.
Queue admission reserves enough space for routed reserve metadata and both reserve forms
obey this configured budget. `HELLO.max_in_flight` is a per-connection bound
through terminal completion; excess requests return protocol BUSY 0005,
NOT_APPLIED, while the connection stays open. Smaller domain limits still
apply (for example, 16 parked Queue reserves).

**Retry policy.** RPC 6050 WORKER_NOT_FOUND is INDETERMINATE: a dispatched
worker may have applied the operation before disconnecting. Retry only when
the application knows the work is idempotent or verifies its outcome.

**Rust embedding API.** The unused `QueueError` and `LeaseError` enums were
removed. Use domain response types and the catalog-backed constants in
`protocol::error_codes`; the removed numeric enums contained wire-1 codes.

Parsed `CronSchedule` values are immutable. Replace direct reads of `minute`,
`hour`, `day_of_month`, `month`, and `day_of_week` with their read-only methods
(for example, `schedule.day_of_week()`). Parse a new expression to change a
schedule. Direct field mutation previously changed only part of the compiled
state and could calculate the wrong next occurrence. Both
`domains::schedule::CronSchedule` and the existing
`domains::schedule::protocol::CronSchedule` path remain available; route parsing
and clock compatibility re-exports also remain available.

`ScheduleDef` is no longer exported from the Schedule root or protocol module.
It represents actor-local caches, monotonic timing and LIST bookkeeping, and
is now internal to the actor. Use `ScheduleCreateEntry` for creation input and
`ScheduleListEntry` for list data; embedded applications needing their own
runtime cache should own that model. These are intentional Rust source changes
and do not change the wire or persisted Schedule formats.

`CronSchedule::next_fire_time`, `try_next_fire_time`, `next_fire_time_with_clock`
and `try_next_fire_time_with_clock` were replaced by
`next_fire_ms(after_epoch_ms)`, which takes and returns milliseconds since the
UNIX epoch. Converting through `Instant` could put a fire time a millisecond off
its minute. `ScheduleListEntry::route` and `cron` are now `Arc<str>`, and
`ScheduleFailureCategory::Limit` was removed because no request answers 7052.

## Midge 0.5.0

Fitz 0.3.0 embeds the published `cntryl-midge` 0.5.0 package. It writes
database FORMAT 9 and SST V5, and uses cloud metadata layout v2, lease v4,
and initialization sentinel v3. The cloud WAL publication catalog remains
v3, but this does not make a 0.4.x cloud prefix compatible. A 0.5.0 engine
rejects the old local format and cloud metadata; there is no in-place upgrade.
An attempted local open can still update writer-lease metadata before it
reports the format error, so perform compatibility checks on a copy.

1. Quiesce all writers and export the required logical application data with
   the old broker or its matching Midge version while it can still read the
   store. Preserve column-family definitions and the application metadata
   needed to reconstruct expiration. Midge's public scans do not expose raw
   TTL timestamps, so explicitly decide how to handle already-expired values.
2. Complete shutdown and preserve a verified copy of the entire original
   database or cloud prefix, independently of the cache, with the matching
   old broker image. Keep this copy for rollback.
3. Import or replay into a new empty database or cloud prefix and a fresh
   cache. Do not copy FORMAT markers, WAL, SST, lease, or metadata files from
   the old store. Fitz does not ship a general export/import tool. A raw row
   import is insufficient when Fitz domain row formats have also changed;
   see the Stream and single-generation format sections in this guide. Replay
   creates new Stream records and does not preserve their original offsets or
   timestamps. Rebuild or reconcile application state and expiration as needed.
4. Qualify the resulting data, reads, writes, TTL behavior, clean shutdown,
   restart, and cloud recovery after complete cache loss before cutover.
   Queue persistence remains best effort; unpersisted backlog and ephemeral
   session, subscription, lease, and inflight state are not recovered.

Rollback requires the preserved 0.4.x store or prefix and matching old broker;
the old binary cannot open the new store. Writes accepted after cutover need
separate reconciliation. Never rewrite format markers. Cloud mode reserves a
quarter of a local storage budget of at least 32 MiB for the SST range cache,
leaving three quarters for WAL, spill, flush, and staging admission; qualify
resource limits for the deployment. See the [Midge 0.5.0 migration guide](https://github.com/cntryl/midge/blob/v0.5.0/docs/operations/migration-guide.md)
and [release notes](https://github.com/cntryl/midge/releases/tag/v0.5.0).

## Midge 0.4.1

The previous Fitz release uses the published crates.io `cntryl-midge` 0.4.1 package. This patch
fixes cloud catalog memory admission during recovery, publication, retirement,
and salvage. Relative to 0.4.0, FORMAT 8, SST V4, catalog v3, lease metadata v3,
and Fitz row encodings are unchanged; this patch alone requires no logical
export/import.

Stop writers, complete orderly shutdown, preserve a verified store and cloud
prefix copy, and qualify reads, writes, shutdown, and recovery with the new
broker at the deployment's actual resource limits. Include complete local-cache
loss for cloud storage. Rollback to a 0.4.0 broker is format-compatible after
clean shutdown, but restores the catalog admission defects and is unsuitable
for affected stores. Pre-0.4 stores still require the logical migration below;
never open the deployed Fitz 0.1.0 prefix directly with the new broker.

## Midge 0.4.0

The official crates.io `cntryl-midge` 0.4.0 release replaced
the 0.3.3 Git pin and introduced database FORMAT 8, SST V4, cloud WAL catalog v3,
and cloud lease metadata version 3. Existing FORMAT 1–7 databases and older
cloud catalogs are rejected; there is no in-place format migration.

Stop writers, preserve the original database and cloud prefix, and export
logical data with the previous broker while it can still read that data.
Preserve application metadata needed to reconstruct TTL expiration. Import
into a fresh database or cloud prefix using the new broker; do not copy old
WAL, lease, catalog, or metadata files into it. Qualify reads, writes, shutdown,
and restart recovery before cutover, including fresh-cache recovery for cloud
storage. Rollback requires the preserved original store and previous broker;
post-export writes require separate reconciliation.

An unknown commit outcome is a terminal storage error: the write may have
committed despite a failed acknowledgement. Reconcile after recovery instead
of blindly retrying. See the [Midge 0.4.0 migration guide](https://github.com/cntryl/midge/blob/v0.4.0/docs/operations/migration-guide.md#032-to-040).

## Midge 0.3.2 to 0.3.3

The previous Fitz development version embedded `cntryl-midge` 0.3.3, pinned to git rev
`d5bcb607b75b1fa5cf5e4f4f910d7e49f9ebe12b` because 0.3.3 is not yet tagged or
published. Relative to 0.3.2, Midge FORMAT 4, SST V4, cloud control formats,
and Fitz row encodings are unchanged, so no logical export/import is required.
Use the same stop, preserve, and qualify-a-copy procedure as the 0.3.1 to 0.3.2
update below.

0.3.3 fixes a false absence on point and bounded prefix reads after SST
publication when a duplicate SST successor boundary spans many retained
versions; Stream epoch reads under Fast Queue pressure could observe it.
Rollback to a 0.3.2 broker can read the same format but restores that defect.

## Midge 0.3.1 to 0.3.2

Relative to 0.3.1, Midge FORMAT 4,
SST V4, cloud control formats, and Fitz row encodings are unchanged. This
dependency update requires no logical export/import for an otherwise compatible
Fitz store. Stop writes, complete broker shutdown, preserve a verified database
and cloud-prefix copy, and qualify reads, writes, and recovery on a separate
copy before cutover; cloud qualification should also cover local-cache loss.

Cloud transactions and active iterators now return `MidgeError::Fenced` after
lease loss, including reads. Fitz propagates storage failures; an operator must
restore healthy writer authority rather than treat those failures as successful
reads or safe mutation retries. The new optional Midge startup timeout is not
enabled by this dependency update.

Rollback uses the preserved pre-upgrade copy with the previous broker image.
Writes after that copy require separate reconciliation, and rollback restores
the Midge defects fixed in 0.3.2. Salvage-mutated stores are excluded from this
rollback procedure. See the [Midge migration guide](https://github.com/cntryl/midge/blob/v0.3.2/docs/operations/migration-guide.md#031-to-032).

## Breaking: Midge 0.3 cloud storage metadata

**A cloud-mode broker (`FITZ_STORAGE_MODE=cloud`) cannot open a storage prefix
written by a broker using Midge 0.2.0.** The Midge 0.3 release line
commits provider-backed control metadata as immutable generations under a
version 2 lease descriptor and DDL registry, and it rejects the legacy lease and
mutable metadata that earlier Fitz releases (Midge 0.2.0) wrote. The broker
fails to start against an old prefix; nothing is migrated in place.

`local` and `memory` storage modes are unaffected: the local on-disk format
(Midge FORMAT 4, SST V4) is unchanged. Still preserve a verified copy of
`FITZ_STORAGE_PATH` before upgrading.

**Required procedure for cloud mode:**

1. Drain the old broker (SIGTERM or `POST /api/v1/runtime/drain`) and let it
   finish shutdown so it releases the Midge writer lease.
2. Preserve the entire original `FITZ_STORAGE_PREFIX` and its
   `FITZ_STORAGE_CACHE_PATH`. They are the only rollback path.
3. Choose one path:
   - **Logical migration.** While Midge 0.2.0 (the old broker's engine) can
     still read the prefix, export every route-family column family's
     key/value contents through Midge's public API. Then create a new empty
     prefix and a fresh local cache with the new broker's Midge 0.3.2 and
     import. Fitz does not ship an export/import tool. Public scans do not
     return expiration timestamps, and Stream rows carry retention TTLs, so an
     importer must recompute each Stream row's remaining TTL from its creation
     time and the configured retention.
   - **Fresh start.** Point the new broker at a new, empty `FITZ_STORAGE_PREFIX`
     and a fresh `FITZ_STORAGE_CACHE_PATH`, then replay or rebuild state from
     your own source of truth. Undelivered Queue messages, Stream history, KV
     state, and Schedule definitions in the old prefix are not carried over.
4. Never copy the old lease, DDL registry, WAL, or metadata objects into the
   new prefix, and never let an old broker open the new prefix.
5. Before switching clients, verify reads, writes, restart recovery, and
   recovery after local-cache loss against the new prefix.

**Rollback:** stop the new broker and return to the preserved original prefix
and cache with the previous broker image. Writes accepted after cutover exist
only in the new prefix and need application-level reconciliation.

See [../development/format-compatibility.md](../development/format-compatibility.md)
for the format detail.

## Historical (wire format 1): Stream error envelope generation 2

Superseded by wire format 2 in 0.3.0, where every Stream error uses the common envelope.

Stream BEGIN, APPEND, COMMIT, ROLLBACK, LAST, GET_METADATA, SUBSCRIBE, and
UNSUBSCRIBE errors now use `[u8 2][u32 BE domain_code][u32 BE message_length][UTF-8 message]`.
READ retains its coded status-1 envelope. Success and notification layouts and
persisted data are unchanged by this error-envelope change.

Deploy updated .NET, TypeScript, Go, Python, and Rust SDKs before the broker.
Updated clients decode both generations; legacy non-READ status-1 errors have
no structured code. Old SDKs cannot decode generation 2, so the broker upgrade
must wait until all consumers have migrated. Roll back the broker first while
keeping the dual-generation clients. No capability negotiation was performed for
this change.

## Historical (wire format 1): Frame-level request correlation

Superseded by wire format 2 in 0.3.0, where every request carries a header correlation.

Adds control message types `CORRELATE` (2), `CORRELATED` (3), and
`SERVER_HELLO` (4). No existing domain payload changes.

**Deploy the broker first**, the opposite order to the error-envelope change
above. The broker echoes a correlation only when the request carried one, so an
un-upgraded SDK sees a byte-identical stream, and `SERVER_HELLO` is safely
ignored by every shipping SDK. Roll SDKs afterwards in any order.

Operationally this closes a live defect: before it, an SDK that pipelined
requests of the same message type could receive another caller's response,
because a long-polling Queue `RESERVE` is answered after a later `RESERVE` that
completed immediately. Until an SDK is upgraded it must keep one in-flight
request per message type.

Broker rollback is safe at any point; correlated clients fall back to the
one-at-a-time path on reconnect. No persisted data is affected.

## Historical (wire format 1): Client-reported session service names

Superseded by wire format 2 in 0.3.0, where `CONNECT` carries the service name.

The broker advertises `CAP_SESSION_METADATA` in `SERVER_HELLO`. A client that
has a configured service name may send `SESSION_METADATA` (5) after seeing that
capability. Older clients ignore `SERVER_HELLO`; newer clients omit the message
when connecting to an older broker. The active-sessions API adds an optional
`service_name` field, omitted when the client does not report one. The value is
display metadata supplied by the client and is not an authenticated identity.
No persisted data changes.

Concurrency conflicts carry `2001`; unclassified backend errors carry `2012`.
Preserve unknown codes and original exceptions. Never classify message wording
or automatically retry a failed append/commit. Applications own command retries.
The release checklist must record exact broker and SDK versions and requalify
Portia's stale-append and pending-batch assertions before release.
