# fitz-e2e

Internal end-to-end tests and fixtures for the Fitz workspace.

The Fitz server integration suite runs a bounded connection storm against the
broker built by Cargo. To run the larger workload against a specific executable:

```sh
cargo build -p fitz --bin fitz --release --locked
FITZ_STORM_BINARY="$PWD/target/release/fitz" cargo test --locked -p fitz --test connection_storm -- --nocapture
```

Run the same driver against baseline and candidate executables on the same host.
It uses local test-only HMAC credentials and memory storage. Each transport gets
three waves of 1,000 attempts with 32 established clients; a quarter of attempts
stall, a quarter use invalid credentials, and the remainder authenticate and
disconnect. Output includes attempt and established-request latency, sampled
process CPU, resident memory and file descriptors, admission and cleanup metrics,
and recovery where the broker exposes the required gauges. `ps` and `lsof` must
be available for process samples.
The output also reports how long the driver took to offer each wave, its 99th
percentile task launch delay, and its own resource samples; check those before
attributing a result to the broker.

## Cloud recovery

The `cloud-integration` feature selects broker recovery tests that require a
Sqrzl service and `FITZ_STORAGE_PROVIDER`. CI runs them for each provider.

The `recovery-qualification` feature adds two sets of tests:

- Stream tests on simulated cloud storage, in `stream_e2e`. They need no
  service, and CI runs them.
- The resource-capped S3 recovery target, `constrained_runtime`. It also needs
  Docker, the AWS CLI, and the pinned images configured by its workflow, which
  is started by hand.

## Stream Sync latency

Build the release broker and the external TCP driver from the workspace root.

```sh
cargo build --locked --release -p fitz --bin fitz
cargo build --locked --release -p fitz-e2e --example stream_sync_latency
target/release/examples/stream_sync_latency target/release/fitz existing 1 1000 100
target/release/examples/stream_sync_latency target/release/fitz new 1 1000 100
target/release/examples/stream_sync_latency target/release/fitz midge 1 1000 100
target/release/examples/stream_sync_latency target/release/fitz existing 1 1000 100 10
```

The next three arguments are writers, total measured commits and total warmups.
An optional last argument sets events per COMMIT (default 1). Each run starts an
isolated local store. The TCP driver authenticates each connection, sends that
many 128-byte APPENDs per BEGIN → APPEND → Sync COMMIT and records client-side
microseconds for each operation and the complete cycle; `append_us` covers all
APPENDs of one COMMIT.
The `cold` row is the first write after startup. `existing` appends to one
stream per writer, `new` uses a distinct stream per event and `split` assigns
each writer its own route family. The direct Midge control writes eight
history/index rows and four heads with one local Sync. A failed request exits
the driver with an error. JSON on stdout includes raw samples and elapsed time.

Use the same driver against paired broker binaries on the same disk. Alternate
their order over three runs for each single-writer case and compare 8 and 32
writers using `existing` and `split`. For diagnostic samples build the broker
with `--features benchkit` and set `RUST_LOG=fitz_stream::commit_timing=debug`.
Use the standard release broker to assess the latency target.
