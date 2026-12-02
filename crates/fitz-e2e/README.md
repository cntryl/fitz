# fitz-e2e

Internal end-to-end tests and fixtures for the Fitz workspace.

## Single-event Stream Sync latency

Build the release broker and the external TCP driver from the workspace root.

```sh
cargo build --locked --release -p fitz --bin fitz
cargo build --locked --release -p fitz-e2e --example stream_sync_latency
target/release/examples/stream_sync_latency target/release/fitz existing 1 1000 100
target/release/examples/stream_sync_latency target/release/fitz new 1 1000 100
target/release/examples/stream_sync_latency target/release/fitz midge 1 1000 100
```

The last three arguments are writers, total measured commits and total warmups.
Each run starts an isolated local store. The TCP driver authenticates each
connection, sends a single 128-byte event per BEGIN → APPEND → Sync COMMIT and
records client-side microseconds for each operation and the complete cycle.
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
