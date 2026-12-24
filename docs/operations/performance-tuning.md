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
`FITZ_STORAGE_MEMTABLE_BYTES`, and check the disk's write rate. There is no
measured value to recommend for a given workload.

## Measuring changes

Run the benchmark closest to the workload, preserve the Fitz and Midge versions,
source revision, configuration, dataset, and variance, and compare equivalent
runs. The benchmark and stress workloads are diagnostic tools, not universal
acceptance gates.
