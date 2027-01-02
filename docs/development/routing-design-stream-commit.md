# Stream Commit, Concurrency, and Global Order

This document specifies the ordering and commit contract for concurrent Stream
appends. The broader routing and delivery rules are in
[routing-design.md](routing-design.md).

## Stream commit, concurrency, and global order

### 10.1 Watermarks do not serialize resources

Resource actors remain the owners of resource-local append order. Each family can
prepare additional resources during storage I/O. One active group per family
can cover resources in several areas and realms.

The broader ordered scopes use two allocation mechanisms:

1. The family ordering coordinator prepares the next global range. An eligible local or cloud
   Sync batch can claim that range in its data transaction. Other appends
   receive a reservation before writing data: synced for a Sync append, and
   below a synced ceiling for a Buffered one.
2. The data transaction reads, conditionally updates, and commits the area and
   realm heads together with all record views.

Use one family-keyed synchronous coordinator as the global ordering authority.
A reservation identifies the batch size, advances only the global allocation
head, and returns one exact global range plus the persisted writer epoch. The
resource data transaction then assigns exact area and realm ranges from their
current committed heads. It uses storage write-conflict detection and bounded
retry when another resource wins either shared counter.

For a batch of `N` records, the resource path reserves this exact global range:

```text
[first_global_offset, first_global_offset + N)
```

For a local Sync or CloudStrict batch with no pending grant and an allocation head equal
to the visible global watermark, the coordinator returns a tentative range.
The data transaction verifies that both the stored allocation head and global
watermark still match the start of the range. It advances both with the batch
in one Sync transaction. A definite allocation conflict falls back to a durable
reservation. A tentative range has no identity outside the transaction and a
failed claim creates no skipped range. Both allocation paths compare the head at
commit so each concurrent grant owns its range exclusively. If a
matching DROP already recorded the current head, the writer takes a separate
grant so a repeated DROP can fence it even while the resource is empty.

The coordinator serializes only this global counter operation. After the grant
returns, the resource transaction holds no area, realm, or family process
guard. Two resources can therefore encode and submit transactions concurrently.
Area/realm write conflicts are retried from the newly committed heads. Global
order is reservation order, not wall-clock completion order; area and realm
order is successful data-transaction commit order.

A Buffered reservation is written without waiting for the disk or the cloud, so
a crash can lose it together with its events. Readers may already have seen
those events and saved a global position behind them. The family therefore keeps
a synced global ceiling, and a Buffered reservation never passes it. The
reservation that would do so raises the ceiling 4,096 offsets beyond its own
range and is itself synced. Recovery continues at the ceiling and resolves
everything below it as skipped. A family that used Buffered commits therefore
skips up to 4,096 global offsets when it recovers, after a clean restart too.
Sync appends neither read nor raise the ceiling.

Resource, area and realm offsets have no ceiling. After a crash they continue
from the last stored event, so the offsets of lost Buffered events are used
again.

Exact-sized reservations are the baseline. Speculative 10,000-offset leases at
realm or global scope can leave unused holes that stall a broad watermark. A
block lease is valid only if rollover, actor shutdown, and disconnect resolve
every unused tail as skipped before later offsets become visible.

### 10.2 Durable allocation heads

The global counter is a reservation head and may be ahead of durable records.
Area and realm counters are committed heads: their updates live in the same
atomic transaction as the records and postings using those offsets. A failed or
abandoned data transaction therefore advances neither counter and cannot freeze
an area or realm frontier.

Every global reservation carries the current persisted family writer epoch.
The data transaction asserts the observed epoch at commit. A recovery
transaction that advances the epoch either follows the old writer’s commit or
forces that writer to abort. Only the new epoch can commit after the fence.

All allocations compare and advance the same counter. A separate grant releases
the coordinator before the resource prepares and commits its data. A batch
claiming its range directly also releases the coordinator before encoding.

Each global reservation has a stable identity and exactly one terminal outcome:

- `Committed`: its data transaction became visible under the selected write
  policy.
- `Skipped`: the transaction failed or was abandoned and no record will ever
  occupy the range.

Retries for the same logical commit reuse its unresolved reservation. A caller
must not allocate a fresh range while the earlier range can still commit. If a
retry changes the logical commit identity, including its event count, the old
reservation is first resolved as skipped and only then may the replacement
range be allocated.

### 10.3 Concurrent data transaction

After the resource obtains a global range, one atomic resource transaction:

1. Reads and transactionally verifies the persisted family writer epoch, then
   includes that key in conflict validation.
2. Reads the current area and realm counters and assigns exact ranges.
3. Resource, area, realm, and global immutable page fragments.
4. Resource, area, realm, and global discriminator rows where present.
5. Realm-resource and applicable global posting fragments.
6. Area and realm counters plus resource metadata; the atomic scope fragments are the durable commit
   evidence used by recovery.
7. For a tentative Sync range, advances the global allocation head and
   watermark through the batch.

Each fragment is keyed by the first offset in its scope. Concurrent commits
write separate fragments.

On success, the resource path reports the exact area, realm, and global ranges
as committed. On terminal failure a separately granted global range is
resolved as skipped; no area or realm range exists to repair. Reporting the
global outcome is part of commit cleanup, not best-effort observability.

### 10.4 Contiguous completion tracking

The global tracker retains resolved ranges ordered by first offset. Given the
exclusive global watermark `W`, it consumes the next range beginning at `W`
and stops at the first unresolved reservation.

For example, if global range `[100, 110)` is slow and `[110, 120)` commits
first, global reads remain bounded below 100. When `[100, 110)` commits or is
durably skipped, the tracker can advance through both ranges in one step.

The tracker uses the persisted watermark for global visibility and watermark
notifications. A tentative Sync range persists it with the event. For
separately reserved ranges, the tracker persists a new checkpoint once all older
ranges are resolved. Local storage uses a buffered write for that separate
checkpoint, so a power loss can discard it. Before accepting traffic, the
synchronous recovery fence restores it from the allocation head and durable
global fragments. If the separate checkpoint write fails, the old watermark
remains visible and the append retains its successful result once the event is
durable. Reads and later completions retry the pending frontier. Notifications,
metrics, and admin projections observe the persisted frontier.

For area and realm reads, `next_offset - 1` is a safe inclusive frontier because
the counter and its records commit atomically. Coordinator actors may persist a
buffered local checkpoint and publish ephemeral watermark notices, but reads and
subscription gating use the maximum of that advisory row and the committed
counter. An absent counter contributes an exclusive offset of zero. A new
scope can report its head with point reads in one snapshot. When a checkpoint
lags after restart, the next queued notice can repair the missing prefix from
that committed counter under the current DROP fence.

Commits that reach the coordinators together, as the members of a group commit
(§10.7) do, are all recorded before any checkpoint is written: each area and
each realm among them gets at most one checkpoint write. A failed write is
retried over every range it covered.

In a watermark notice, `watermark` is the latest persisted frontier and
`previous` is the frontier before the last checkpoint write. That step can span
many commits, and a notice replaced within the debounce interval is not sent,
so a subscriber must not treat `previous` as the `watermark` of the last notice
it received.

Coordinator capacity is bounded without evicting live actors. A full
coordinator pool or mailbox can lose an ephemeral notice; it cannot discard an
existing coordinator or hide durable history.

A skipped offset is below the watermark but has no record. Readers advance over
it exactly as they advance over an expired/tombstoned offset.

### 10.5 Failure and restart rules

No global reserved range may remain permanently unresolved:

- Normal transaction failure resolves the reservation as skipped.
- Actor/session teardown resolves every reservation that can no longer commit,
  also when the client left while its COMMIT was running. If the outcome of that
  COMMIT is unknown, recovery decides about its range.
- A skipped range is never granted again, even if its checkpoint could not be
  stored yet.
- A family coordinator failure fails the family closed until recovery; a new
  coordinator is not allowed to overlap old in-flight commits.
- Recovery first stops new reservations, atomically advances the family writer
  epoch with synchronous durability, and installs that epoch in the new
  coordinator. Every old-epoch transaction must fail its transactional epoch
  guard even if it began before the fence was advanced.
- Only after the fence is durable may recovery inspect global page-fragment
  evidence, classify every absent reservation below the allocation head as
  skipped, and persist the allocation head, or the global ceiling if that is
  higher, as the repaired resolved frontier
  before accepting Stream traffic. The repaired frontier may be beyond the
  highest durable record precisely because fenced missing reservations are now
  terminal skipped ranges.

The storage engine must provide a conditional/serializable epoch check whose
success cannot race a committed epoch increment. If it cannot, recovery fails
closed; a process-local generation check is insufficient. Epoch exhaustion also
fails closed. Missing rows from a transaction with durable commit evidence are
corruption, not an aborted reservation.

### 10.6 Capacity consequence

True global order requires one cheap allocation sequence per family. It does
not require one body-write sequence per family. A sharded global counter is not
equivalent because merging shards removes the single contiguous cursor and
recreates the composite-order problem.

Capacity work therefore focuses on batch size, allocation-head latency,
immutable fragment density, completion-map size, watermark persistence
coalescing, and parallel resource transactions. Independent `RouteFamily`
values remain fully parallel.

### 10.7 Family group commit

The actor validates session ownership and the optional write count, takes
the pending batch with its expected offset and DROP fence, and captures the
committed area, realm and global ends. A synchronous worker checks the storage
guards and persists the group. A lone commit can start immediately. When
messages already wait, the actor stages up to 64 distinct Sync resources within
the batch byte limit. It flushes after that initial backlog or when the mailbox
empties. During persistence it can prepare the next group. Buffered batches
use their own transaction.

The group is one storage transaction. It claims one contiguous global range
for all members in the transaction (as in §10.1) and assigns each member its
area, realm and global offsets in staging order from the committed heads. Each
member keeps its own expected-offset check and DROP fence. The transaction
asserts the allocation head once and every member's deletion cutoffs, so a
competing grant or DROP aborts the whole group without writing anything.

Each member gets the outcome it would get alone:

- A member whose stored resource offset no longer matches, whose resource was
  dropped or that has a pending reservation leaves the group and commits alone
  through the single-resource path. The rest commit together.
- If the group cannot claim its range in the transaction (an outstanding gap,
  or a DROP fence at the current head) or the transaction aborts on a
  conflict, every member commits alone.
- If the storage outcome is unknown, every member reports the ambiguous
  failure and global ordering is recovered once, as for a single commit.

An eligible CloudStrict group, including a single commit, also writes one
advisory checkpoint per affected area and realm. The last member in each scope
carries the previous and new checkpoint into finalization. Even a coordinator
created after the write can publish the correct step without another transaction.
Provider acknowledgement precedes publication and success. Reservation gaps,
DROP fences, definite conflicts and size limits retain the single-resource
fallback. Ambiguous submissions enter recovery without blind resubmission.

An exact READ, LAST or GET_METADATA on a pending resource waits with its
delivery credit. Independent resources can finish immediately. Broader reads
use the previously committed ends before scanning records or postings, creating
markers, or advancing cursors. A registered filter stays charged while a read
holds it, even if RELEASE retires the handle. A failed verification stays
closed while storage recovery is unresolved.

Finalization updates the actor, schedules notifications and routes each reply.
The reserved completion slot bypasses both ordinary lanes. Disconnect invalidates
unstarted work. The actor reconciles submitted writes without restoring a
closed session. Compaction, checkpoint retries, restore batches and DROP writes
share the bounded workers and serialize with writes for that family.
