# Single-connection multiplexing

## Reproducing the workload

```sh
cargo bench --locked -p fitz-e2e --features benchkit --bench tier4_connection_multiplexing
```

Eight writers share one route family. Each writer runs a closed loop of
BEGIN, one APPEND and a Sync COMMIT on its own resource. They either
share one connection or use one connection each. The first writer also sends
an exact READ of a seeded resource, a registered area READ limited to four
events and a KV GET when it issues a COMMIT. Each probe has at most one
request pending. The eight-connection case keeps those probes on the first
writer's connection.

Each sample starts a fresh in-memory broker, connects and seeds history.
Writers start new saves for two seconds. Throughput divides completed saves
by elapsed time including the final drain. A storage hook optionally waits
200 ms once per successful data transaction before the actor can publish
the result. The delay models acknowledgement time. It does not measure a
live cloud provider. Short runs and the small number of slow probes make
these percentiles diagnostic. Timing thresholds stay outside CI.

The harness prints one JSON line per sample. It fails on an unexpected error,
BUSY response or timeout. Admission time runs from transport arrival to the
first domain admission attempt. Storage time covers the transaction call and
any injected delay. Group size divides successful saves by data transactions.
Peak pending sums the individual connection peaks. The client and broker run
in one process. RSS and thread count are sampled after draining, before
broker shutdown. RSS includes retained history, measurements and allocator
reuse across trials. It does not isolate the cost of a request slot.

## Cloud behavior

```sh
cargo test --locked -p fitz-e2e --features recovery-qualification --test stream_e2e -- multiplexing
cargo test --locked -p fitz-stream --lib -- strict_cloud_group group_checkpoints
```

The simulated provider tests hold back WAL acknowledgement and check the
committed prefix on both transports. Separate tests hold one transaction
open while two independent commits arrive through one connection. The two
later saves share a second transaction. The store test checks the strict
write option and the checkpoint rows for a group and a single commit.
The coordinator test checks the previous and current offsets in notifications
after a fresh coordinator reads the new checkpoint.

## Local comparison

Measured on macOS arm64 with Rust 1.100.0, release optimizations and
loopback sockets. The baseline is `main` at `615f8247` with the same
benchmark, test fixture and timing probes. The candidate is `c217b72c`.
Each combination of transport, connection count and delay ran three times
in sequence. Reported rates
and percentiles are medians across samples. No sample hit BUSY or timed out.

| Transport | Delay (ms) | Baseline saves/s, 1 conn. | Baseline, 8 | New saves/s, 1 conn. | New, 8 | New 1 as % of 8 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP | 0 | 6,433.49 | 12,391.72 | 19,061.95 | 16,288.69 | 117.0% |
| WebSocket | 0 | 6,486.33 | 11,676.80 | 18,847.42 | 14,958.79 | 126.0% |
| TCP | 200 | 4.90 | 14.69 | 16.80 | 18.66 | 90.0% |
| WebSocket | 200 | 4.91 | 14.63 | 18.21 | 16.70 | 109.1% |

With 200 ms of delay, the highest p95 across all new READ and GET samples
was 4.715 ms. The proposed targets are less than 100 ms for those probes,
at least 80% of the eight-connection save rate on one connection and no
more than a 10% throughput regression on fast storage.

The candidate was measured again at `b3cfe0c5`, which bounds pending frames and
drains received ones at disconnect. Medians, without errors:

| Transport | Delay (ms) | Saves/s, 1 conn. | Saves/s, 8 | 1 as % of 8 |
| --- | ---: | ---: | ---: | ---: |
| TCP | 0 | 18,812.49 | 16,285.20 | 115.5% |
| WebSocket | 0 | 18,453.73 | 14,778.40 | 124.9% |
| TCP | 200 | 20.02 | 16.81 | 119.1% |
| WebSocket | 200 | 18.23 | 17.15 | 106.3% |

With 200 ms of delay, the highest p95 across READ and GET samples was 6.899 ms.
The tables below are from `c217b72c`.

### Multiplexed latency

Each cell shows p50 / p95 / p99 in microseconds.

| Transport | Delay (ms) | Conn. | Save | Exact READ | Registered READ | KV GET | Admission | Storage |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP | 0 | 1 | 409 / 575 / 697 | 75 / 129 / 157 | 91 / 143 / 174 | 50 / 78 / 96 | 3 / 15 / 30 | 48 / 84 / 96 |
| TCP | 0 | 8 | 480 / 660 / 793 | 87 / 148 / 174 | 111 / 170 / 200 | 58 / 95 / 114 | 2 / 9 / 19 | 51 / 89 / 105 |
| WebSocket | 0 | 1 | 414 / 576 / 692 | 77 / 133 / 166 | 94 / 147 / 181 | 56 / 81 / 96 | 5 / 13 / 20 | 48 / 84 / 96 |
| WebSocket | 0 | 8 | 522 / 697 / 815 | 96 / 162 / 189 | 118 / 183 / 215 | 63 / 103 / 125 | 3 / 11 / 22 | 52 / 90 / 114 |
| TCP | 200 | 1 | 408420 / 611130 / 615778 | 225 / 248 / 248 | 266 / 326 / 326 | 208 / 274 / 274 | 14 / 54 / 66 | 204990 / 205396 / 205396 |
| TCP | 200 | 8 | 411243 / 613631 / 613643 | 191 / 331 / 331 | 229 / 405 / 405 | 182 / 300 / 300 | 10 / 43 / 55 | 204744 / 205338 / 205338 |
| WebSocket | 200 | 1 | 410062 / 617958 / 617973 | 180 / 300 / 300 | 190 / 362 / 362 | 166 / 284 / 284 | 32 / 79 / 93 | 204642 / 205338 / 205338 |
| WebSocket | 200 | 8 | 411231 / 607249 / 617127 | 194 / 316 / 316 | 246 / 379 / 379 | 183 / 352 / 352 | 15 / 57 / 105 | 204084 / 205552 / 205552 |

### Multiplexed throughput and resources

Rates show the three trials in order. Group size pools saves and
transactions across the trials. Pending, RSS and threads use the largest
observed value among the trials.

| Transport | Delay (ms) | Conn. | Saves/s | Saves/txn | Pending | RSS (MiB) | Threads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP | 0 | 1 | 18,743.28 / 19,109.79 / 19,061.95 | 3.08 | 11 | 174.5 | 30 |
| TCP | 0 | 8 | 16,213.91 / 16,290.49 / 16,288.69 | 3.01 | 11 | 176.1 | 30 |
| WebSocket | 0 | 1 | 18,910.18 / 18,516.57 / 18,847.42 | 3.05 | 11 | 174.7 | 30 |
| WebSocket | 0 | 8 | 14,957.41 / 14,958.79 / 14,963.55 | 2.89 | 11 | 177.1 | 30 |
| TCP | 200 | 1 | 16.80 / 17.03 / 16.69 | 3.44 | 11 | 177.1 | 30 |
| TCP | 200 | 8 | 18.66 / 19.47 / 17.89 | 3.82 | 11 | 178.5 | 30 |
| WebSocket | 200 | 1 | 18.61 / 17.09 / 18.21 | 3.68 | 11 | 177.1 | 30 |
| WebSocket | 200 | 8 | 18.62 / 16.70 / 16.68 | 3.54 | 11 | 178.5 | 30 |

### Baseline latency

Each cell shows p50 / p95 / p99 in microseconds.

| Transport | Delay (ms) | Conn. | Save | Exact READ | Registered READ | KV GET | Admission | Storage |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP | 0 | 1 | 1153 / 1617 / 3454 | 281 / 431 / 1004 | 318 / 477 / 1135 | 335 / 503 / 1160 | 290 / 667 / 958 | 23 / 32 / 50 |
| TCP | 0 | 8 | 590 / 977 / 1365 | 497 / 742 / 828 | 679 / 1040 / 1166 | 709 / 1065 / 1205 | 2 / 425 / 697 | 49 / 83 / 105 |
| WebSocket | 0 | 1 | 1170 / 1443 / 3424 | 283 / 383 / 1041 | 319 / 422 / 1163 | 339 / 443 / 1181 | 287 / 658 / 901 | 23 / 32 / 48 |
| WebSocket | 0 | 8 | 630 / 1032 / 1433 | 525 / 787 / 862 | 716 / 1098 / 1205 | 750 / 1126 / 1228 | 3 / 445 / 732 | 52 / 91 / 107 |
| TCP | 200 | 1 | 1628111 / 1633240 / 1633240 | 201833 / 204527 / 204527 | 202013 / 204690 / 204690 | 202112 / 204762 / 204762 | 201280 / 1426745 / 1428104 | 202973 / 205148 / 205148 |
| TCP | 200 | 8 | 412160 / 817013 / 823606 | 411628 / 616855 / 616855 | 412553 / 818752 / 818752 | 412606 / 818819 / 818819 | 8 / 410377 / 616801 | 203285 / 205149 / 205149 |
| WebSocket | 200 | 1 | 1628453 / 1636256 / 1636256 | 202371 / 206045 / 206045 | 202548 / 206225 / 206225 | 202643 / 206288 / 206288 | 201220 / 1422495 / 1429339 | 202142 / 205151 / 205151 |
| WebSocket | 200 | 8 | 411374 / 820312 / 821537 | 407886 / 613775 / 613775 | 408178 / 818579 / 818579 | 408485 / 818656 / 818656 | 17 / 408317 / 613722 | 203894 / 205371 / 205371 |

### Baseline throughput and resources

Rates show the three trials in order. Group size pools saves and
transactions across the trials. Pending, RSS and threads use the largest
observed value among the trials.

| Transport | Delay (ms) | Conn. | Saves/s | Saves/txn | Pending | RSS (MiB) | Threads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP | 0 | 1 | 6,179.23 / 6,433.49 / 6,637.17 | 1.00 | 11 | 98.2 | 29 |
| TCP | 0 | 8 | 12,391.72 / 12,303.73 / 12,529.21 | 2.53 | 11 | 144.1 | 35 |
| WebSocket | 0 | 1 | 6,486.33 / 6,402.50 / 6,514.06 | 1.00 | 11 | 98.6 | 29 |
| WebSocket | 0 | 8 | 10,165.99 / 11,676.80 / 11,955.54 | 2.53 | 11 | 144.5 | 35 |
| TCP | 200 | 1 | 4.92 / 4.89 / 4.90 | 1.00 | 11 | 144.8 | 35 |
| TCP | 200 | 8 | 13.05 / 15.81 / 14.69 | 2.97 | 11 | 145.3 | 35 |
| WebSocket | 200 | 1 | 4.91 / 4.91 / 4.91 | 1.00 | 11 | 144.9 | 35 |
| WebSocket | 200 | 8 | 14.63 / 14.63 / 15.86 | 3.08 | 11 | 145.3 | 35 |
