# Performance guidance

Fitz publishes no universal performance target. Results depend on hardware,
data shape, cache warmth, storage mode, and durability policy.

## Storage tuning

Midge uses cgroup-aware memory and process/CPU-quota defaults unless Fitz
receives an explicit override:

- `FITZ_STORAGE_MEMORY_BUDGET_MIB` sets the engine memory ceiling.
- `FITZ_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_MIB` sets a separate startup WAL
  recovery allowance for cloud-backed storage. If unset, Midge derives the
  recovery allowance from the engine memory budget. Explicit recovery memory
  is used during startup and is checkpointed before Midge admits runtime work.
- `FITZ_STORAGE_CPU_MILLICORES` sets the storage worker CPU allowance.
- `FITZ_STORAGE_MEMTABLE_MIB` overrides the memtable size.

Measure memory and CPU usage before tightening a budget. A tight memory ceiling
can trigger earlier write or read backpressure and is not a throughput guarantee.

All route families share the memory for writes that are not flushed yet. Midge
rejects a commit with `write stalled for CF N` while that memory is
full, and `N` is the route family. Stream waits up to 30 seconds for a flush and
then answers `Stream storage admission remained stalled for its 30-second budget
in route family N`. If that error recurs, flushing does not keep up with the
writes of all domains together. Give the engine more memory with
`FITZ_STORAGE_MEMORY_BUDGET_MIB`, or remove a smaller explicit
`FITZ_STORAGE_MEMTABLE_MIB`, and check the disk's write rate. For local
storage there is no measured value to recommend for a given workload.

### Memory for cloud storage

In cloud mode, give the engine at least 256 MiB. Set
`FITZ_STORAGE_MEMORY_BUDGET_MIB=256` or more, or leave it unset and give
the container at least 512 MiB, because the default is half of the container's
memory limit. The broker logs a warning at startup when the budget is smaller.

Midge publishes metadata to the cloud with each flush and compaction. Since
0.11.7, flushes have a separate allowance for this work. Midge sizes the
reservation from the encoded metadata, the space needed to decode it and the
changes to publish. A flush can now release its memory even when writes have
filled the space available to them. Compaction still uses a fifth of the
storage budget, up to 256 MiB.

Long keys and many files increase the space needed. If the reservation does
not fit, storage can refuse writes with `write stalled for CF N`,
`column family N has no free L0 slot` or `pending memtable growth requires`.
KV, Queue, Stream and Schedule share the engine. If writes stay blocked and
the log reports a reservation larger than the available pool, raise
`FITZ_STORAGE_MEMORY_BUDGET_MIB` and restart.

At startup, Schedule reads the stored definitions and pending claims. Since
0.11.8, Midge reads the full index of one file at a time and keeps a compact
list of block locations for each overlapping file. Long routes still increase
the memory needed to decode keys. If a scan runs out of storage memory,
the startup error names `FITZ_STORAGE_MEMORY_BUDGET_MIB`. Raise it and start
again.

Schedule retries four times per second and fires again as soon as storage accepts
writes. After 30 seconds without success it logs `Storage keeps refusing schedule
claims, so nothing in this family fires` with the cause, and names the memory
budget if memory is short. When no claim is refused any more, it logs `Storage no
longer refuses schedule claims of this family`. Queue counts such commits in
`fitz_queue_admission_budget_exhausted_total`. With `OTEL_METRICS_EXPORTER=otlp`,
`midge.write.stalls` and `midge.compaction.failures` cover the whole engine.

Long keys need more in every domain, because the metadata of each flush holds
keys. A key contains the name that the client chose, such as the route of a
schedule or the key of a KV entry. In an earlier test against Midge alone, with
256 MiB and a flush after each row, 600 flushes with keys of 4 KiB passed. With
keys of 16 KiB, the 74th was refused at first, and the 96th for the 400 seconds
that the test waited. These results predate the changes in 0.11.7.

In these runs, 1,000 schedules with 4 KiB routes fired and reloaded at 256 MiB.
These figures come from Midge's simulated cloud. All schedules were due every
minute, at up to ten times the real pace, for four to fifteen minutes:

| Schedules | Route | Payload | Budget | Midge | Fires | Restart afterwards (data files) |
| ---: | ---: | ---: | ---: | --- | --- | --- |
| 1,000 | 100 bytes | 60,000 bytes | 128 MiB | 0.11.3 | yes, with short pauses | yes (6) |
| 1,000 | 100 bytes | 60,000 bytes | 256 MiB | 0.11.3 | yes | yes (2) |
| 10,000 | 100 bytes | 15,000 bytes | 256 MiB | 0.11.3 | yes | yes (9) |
| 1,000 | 1 KiB | 15,000 bytes | 256 MiB | 0.11.4 | yes | yes (4, 5) |
| 1,000 | 4 KiB | 15,000 bytes | 32 MiB | 0.11.4 | stops after 2,700 to 4,700 occurrences | not measured |
| 1,000 | 4 KiB | 15,000 bytes | 64 MiB | 0.11.4 | yes, with pauses of up to two minutes | yes (13), then more pauses |
| 1,000 | 4 KiB | 15,000 bytes | 128 MiB | 0.11.4 | yes | yes (5, 7) |
| 1,000 | 4 KiB | 15,000 bytes | 256 MiB | 0.11.4 | yes | yes (5 to 9) |
| 1,000 | 4 KiB | 15,000 bytes | 32 MiB | 0.11.6 | stopped after 2,352 acknowledgements | admission timed out (51) |
| 1,000 | 4 KiB | 15,000 bytes | 256 MiB | 0.11.6 | 8,000 acknowledgements | yes (7) |
| 1,000 | 4 KiB | 15,000 bytes | 32 MiB | 0.11.7 | 6,000 acknowledgements at normal speed | yes (29) |
| 1,000 | 4 KiB | 15,000 bytes | 32 MiB | 0.11.7 | 8,000 acknowledgements at ten times normal speed | index too large (35) |
| 1,000 | 4 KiB | 15,000 bytes | 256 MiB | 0.11.7 | 8,000 and 15,000 acknowledgements in separate runs | yes (7 each) |
| 1,000 | 4 KiB | 15,000 bytes | 32 MiB | 0.11.8 | 8,000 acknowledgements at ten times normal speed | yes (22) |
| 1,000 | 4 KiB | 15,000 bytes | 256 MiB | 0.11.8 | 8,000 acknowledgements at ten times normal speed | yes (7) |

The two 0.11.6 runs in the table used the Schedule domain directly with its
clock running at ten times the normal rate. At 32 MiB, acknowledgements
stopped for 180 seconds and shutdown exceeded 30 seconds. The engine
reopened, but writes were still blocked after 60 seconds. At 1 GiB, the
same store loaded all 1,000 schedules and 32 pending claims. At 256 MiB,
a fresh store reopened with all 1,000 schedules and no pending claims.

A separate 32 MiB run at the normal rate stopped at 2,384 acknowledgements.
Both 32 MiB runs logged the recommendation to raise the storage budget.

The 0.11.7 runs also used the Schedule domain directly. At 32 MiB, the normal
run saw 18 failed acknowledgement attempts and the accelerated run saw 32.
Both finished with no pending claims and shut down cleanly. In the accelerated
run, the write stall cleared after restart, but the indexes did not fit during
Schedule startup. At 1 GiB the same store loaded all 1,000 schedules and 8,000
acknowledgements. Both 256 MiB runs used the accelerated clock and had no
failed acknowledgements.

Both 0.11.8 runs reloaded all 1,000 schedules with no pending claims. At
32 MiB, 40 acknowledgement attempts needed a retry. At 256 MiB none did.
The number of overlapping files varies, so check more than one restart
before choosing a smaller budget.

A separate 8 MiB test with Midge 0.11.8 rewrote 48 schedules with long routes and 30,000-byte
payloads across 17 files. The full scan ran out of memory for decoded keys.
Fitz then read them in smaller pages, which loaded all 48 schedules. After startup updated the overdue
fire times, the next shutdown exceeded 30 seconds because the metadata
needed more than the entire maintenance pool. With Midge 0.12.0 the same
schedules do not load at 20 MiB or less, and load at 24 MiB. With Midge revision
ee35c6ff they load at 12 MiB and not at 8 MiB. Smaller pages no longer helped in
any case we tried, so Fitz does not retry with them any more. Use the recommended
budget for cloud storage. See [Midge issue 1408](https://github.com/cntryl/midge/issues/1408).

In cloud mode, storage accepts at most 1/16 of the memory budget in one
transaction: 16 MiB at 256 MiB. Each Stream COMMIT is one transaction. Storage
counts a batch at two to five times the bytes that do not compress, plus about
560 bytes per event, and discriminators at up to 20 times their length. A batch
can therefore be refused below the 10 MiB that Stream accepts. The client gets
`2008`, and the broker logs `storage refused a Stream batch for its size`. Split
such batches or raise `FITZ_STORAGE_MEMORY_BUDGET_MIB`. Storage that counts a
10 MiB batch at 45 MiB needs 720 MiB. These figures were measured with Midge
0.13.0.

## Measuring changes

Run the benchmark closest to the workload, preserve the Fitz and Midge versions,
source revision, configuration, dataset, and variance, and compare equivalent
runs. The benchmark and stress workloads are diagnostic tools, not universal
acceptance gates.
