# Performance guidance

Fitz publishes no universal performance target. Results depend on hardware,
data shape, cache warmth, storage mode, and durability policy.

## Storage tuning

Midge uses cgroup-aware memory and process/CPU-quota defaults unless Fitz
receives an explicit override:

- `FITZ_STORAGE_MEMORY_BUDGET_BYTES` sets the engine memory ceiling.
- `FITZ_STORAGE_CPU_MILLICORES` sets the storage worker CPU allowance.
- `FITZ_STORAGE_MEMTABLE_BYTES` overrides the memtable size.

Measure memory and CPU usage before tightening a budget. A tight memory ceiling
can trigger earlier write or read backpressure and is not a throughput guarantee.

## Measuring changes

Run the benchmark closest to the workload, preserve the Fitz and Midge versions,
source revision, configuration, dataset, and variance, and compare equivalent
runs. The benchmark and stress workloads are diagnostic tools, not universal
acceptance gates.
