# KV and Stream Domain Snapshots

Fitz exposes route-pattern snapshots for committed KV values and readable
Stream history through `Runtime::capture_kv_snapshot`,
`Runtime::restore_kv_snapshot`, `Runtime::capture_stream_snapshot`, and
`Runtime::restore_stream_snapshot`. Selectors name the domain and route family
explicitly; the family is never inferred from the realm or route pattern.

Artifacts are versioned JSON envelopes with a SHA-256 checksum. Restore parses
and validates the complete artifact, selector, family, counts, and contents
before it sends a mutation command. Resource identities must be exact concrete
routes under the selected domain's grammar; wildcard patterns are allowed only
in selectors. A malformed resource invalidates the complete artifact, even when
its checksum is valid or other resources are valid. Keep the encoded bytes with
the application backup that owns them; Fitz does not schedule, upload, or inventory artifacts.

## KV

Capture reads committed rows in one family-scoped read transaction. Exact
selectors include an empty resource when no values exist. Realm-wide selectors
include only resources with committed user rows. Inventory metadata is not a
source of capture truth because it can lag committed writes.

Restore runs on the selected family actor and replaces each selected concrete
resource in its own storage transaction. Resources created after capture are
cleared even when they are absent from the artifact. A failure leaves earlier
resource transactions committed; the error identifies completed routes. There
is no cross-resource atomicity claim.

Restore does not wait for client transactions. Before it mutates anything, it
checks every target resource. If any target is still locked by an open
read-write transaction, the whole restore is rejected with an error naming
that route, and no other transaction is expired. The restore is also rejected
while the outcome of an earlier write to a target resource is unknown. Otherwise
it expires the idle resource locks the same way a read-write `BEGIN` does and
proceeds. Retry after that transaction commits, rolls back, or expires, or after
storage has settled the earlier write.

After each resource transaction commits, restore routes one live KV watch
notification for that resource route, the same way a client commit does. The
mutation count is the number of rows the restore deleted plus the number it
wrote; a resource with neither produces no notification. Like other KV
notifications, these are live and ephemeral: watchers that are not connected
during the restore do not receive them later.

## Stream

Capture reads one frozen committed-storage snapshot outside the family actor.
Exact selectors look up their resource metadata directly. Pattern selectors
walk matching metadata ranges and read resource history a page at a time.
`Runtime::visit_stream_snapshot` passes ordered resource chunks to a caller
provided visitor. Chunks for a resource carry the same exclusive watermark.
Returning an error from the visitor stops capture and releases the storage
snapshot. Each chunk includes only events readable at capture time, including
the normal expiration rules. An event keeps its body, metadata and
discriminator, so a filtered read of the restored history finds the same
events.

`Runtime::capture_stream_snapshot` assembles the versioned JSON artifact for
small exports. It enforces a 64 MiB in-memory capture budget. Use the visitor for
larger exports and store chunks incrementally.

Restore checks that the destination scope has no committed history before
starting. A single restore per route family submits synchronous batches of up
to 64 events and 2 MiB, giving normal broker work a turn between batches. Each
batch checks the expected resource offset and preserves the resource's
deletion fence across the restore. A competing append or DROP can make a
later batch fail, so quiesce writers to the destination scope when restoring
an artifact. The response reports completed resources and the record
count committed in the resource that failed. Earlier successful batches stay committed.

An append session on a restored resource, opened before the restore or between
two batches, stays open. It never holds back restored events: READ, LAST and
GET_METADATA answer with them. A session that had appended before a batch was
committed gets `2050` (concurrency conflict) on COMMIT, so it cannot overwrite
or reorder them; the client rolls it back. A session that had not appended yet
must pass the new end of the resource as the `expected_offset` of its first
APPEND. A batch fails if a session committed to the resource before it.

Restore appends the events as new ones. Replay assigns new offsets, and
`created_at` becomes the time of the restore, because the artifact does not
hold the original one. An event with a time to live starts it again. An
application that needs the original time should keep it in the event.

The discriminator is an optional field of a record. Older artifacts do not have
it, and they restore without discriminators: the values are not in the
artifact. Fitz 0.5.4 and earlier reject an artifact in which any event has a
discriminator. They still accept one without discriminators.

An artifact does not contain the trace contexts of events, so restored events
have none. An unknown record field would make older versions reject the artifact.

KV and Stream captures are separate operations and do not form one consistent
cross-domain cut. These APIs are domain data movement primitives, not a
whole-platform backup, cloud-provider backup, or recovery orchestration system.
