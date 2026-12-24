# Performance guidance

Fitz publishes no universal performance target. Results depend on hardware,
data shape, cache warmth, storage mode, and durability policy.

## Storage tuning

Midge uses cgroup-aware memory and process/CPU-quota defaults unless Fitz
receives an explicit override:

- `FITZ_STORAGE_MEMORY_BUDGET_BYTES` sets the engine memory ceiling.
- `FITZ_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_BYTES` sets a separate startup WAL
  recovery allowance for cloud-backed storage. If unset, Midge derives the
  recovery allowance from the engine memory budget. Explicit recovery memory
  is used during startup and is checkpointed before Midge admits runtime work.
- `FITZ_STORAGE_CPU_MILLICORES` sets the storage worker CPU allowance.
- `FITZ_STORAGE_MEMTABLE_BYTES` overrides the memtable size.

Measure memory and CPU usage before tightening a budget. A tight memory ceiling
can trigger earlier write or read backpressure and is not a throughput guarantee.

All route families share the memory for writes that are not flushed yet. Midge
rejects a commit with `Memory budget exceeded for CF N` while that memory is
full, and `N` is the route family. Stream waits up to 30 seconds for a flush and
then answers `Stream storage admission remained stalled for its 30-second budget
in route family N`. If that error recurs, flushing does not keep up with the
writes of all domains together. Give the engine more memory with
`FITZ_STORAGE_MEMORY_BUDGET_BYTES`, or remove a smaller explicit
`FITZ_STORAGE_MEMTABLE_BYTES`, and check the disk's write rate. For local
storage there is no measured value to recommend for a given workload.

### Memory for cloud storage

In cloud mode, give the engine at least 256 MiB. Set
`FITZ_STORAGE_MEMORY_BUDGET_BYTES=268435456` or more, or leave it unset and give
the container at least 512 MiB, because the default is half of the container's
memory limit. The broker logs a warning at startup when the budget is smaller.

With every flush, Midge also publishes its metadata to the cloud. For that it
reserves up to 32 times the size of the metadata from a fifth of the budget. The
metadata grows with each flush, with the number of data files and with the length
of the keys, and can pass 1 MiB before Midge compacts it. If the reservation does
not fit, flushes fail, and storage refuses writes with `Memory budget exceeded
for CF N`, `column family N has no free L0 slot` or `pending memtable growth
requires`. With Midge 0.11.3 this can last until the broker restarts, and it
comes back with the same budget. KV, Queue, Stream and Schedule share the engine,
so all of them are affected.

Schedule retries four times per second and fires again as soon as storage accepts
writes. After 30 seconds without success it logs `Storage keeps refusing schedule
claims, so nothing in this family fires` with the cause, and names the memory
budget if memory is short. When no claim is refused any more, it logs `Storage no
longer refuses schedule claims of this family`. Queue counts such commits in
`fitz_queue_admission_budget_exhausted_total`. With `OTEL_METRICS_EXPORTER=otlp`,
`midge.write.stalls` and `midge.compaction.failures` cover the whole engine.

Long keys need more in every domain, because the metadata of each flush holds
keys. A key contains the name that the client chose, such as the route of a
schedule or the key of a KV entry. In a test against Midge alone, with 256 MiB and
a flush after each row, 250 flushes with keys of 4 KiB passed, but with keys of
16 KiB the 80th was refused. No budget has been measured to be enough for keys of
that length.

For schedules, take 512 MiB for 1,000 routes of 1 KiB, and 1 GiB for 1,000 routes
of 4 KiB. To start, and to compact, Midge holds the keys of many data files in
memory at once, and every occurrence writes its route again. These figures come
from Midge 0.11.3 with its simulated cloud. All schedules were due every minute, at
up to ten times the real pace, for four to eight minutes:

| Schedules | Route | Payload | Budget | Fires | Restart afterwards (data files) |
| ---: | ---: | ---: | ---: | --- | --- |
| 1,000 | 100 bytes | 60,000 bytes | 128 MiB | yes, with short pauses | yes (6) |
| 1,000 | 100 bytes | 60,000 bytes | 256 MiB | yes | yes (2) |
| 10,000 | 100 bytes | 15,000 bytes | 256 MiB | yes | yes (9) |
| 1,000 | 1 KiB | 15,000 bytes | 256 MiB | yes | yes (4), fails (8) |
| 1,000 | 1 KiB | 15,000 bytes | 512 MiB | only measured after a restart | yes (8) |
| 1,000 | 4 KiB | 15,000 bytes | 32 MiB | stops after 1,600 to 2,700 occurrences | fails (10) |
| 1,000 | 4 KiB | 15,000 bytes | 128 MiB | stops after 23,000 occurrences | fails (19) |
| 1,000 | 4 KiB | 15,000 bytes | 256 MiB, 512 MiB | yes | fails (10, 6) |
| 1,000 | 4 KiB | 15,000 bytes | 1 GiB | only measured after a restart | yes (6, 10) |

If a start fails with `scan schedule rows failed: Resource limit: SST index
requires`, or `SST trie requires`, start again with a larger budget. No data is
lost. Whether it fails depends on how many data files wait for compaction at that
moment, so test more than one restart before you settle on a smaller budget.

## Measuring changes

Run the benchmark closest to the workload, preserve the Fitz and Midge versions,
source revision, configuration, dataset, and variance, and compare equivalent
runs. The benchmark and stress workloads are diagnostic tools, not universal
acceptance gates.
