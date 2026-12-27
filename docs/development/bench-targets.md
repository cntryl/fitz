# Benchmark targets

Each crate's Cargo manifest registers its benchmark targets. The benchmark
workflows run on the primary x86_64 target (`ubuntu-24.04`), upload
diagnostic reports, and support manual dispatch.
Cloud recovery qualification is a separate acceptance lane, not a throughput
benchmark. It requires an exact source commit and immutable runtime and provider
images supplied to the manual workflow.

| Workflow | Coverage | Trigger (UTC) |
| --- | --- | --- |
| **Bench / Tiers 1–3** (`bench-tiers.yml`) | Hot paths, subsystems, and system benches | Manual or Monday at 05:17 |
| **Bench / Tier 4 Gates** (`bench-gates.yml`) | Tier 4 cross-component gates, ladders, and contention | Manual or Wednesday at 05:17 |
| **Bench / Endurance** (`bench-endurance.yml`) | Sustained pressure, concurrency, and queue drain workloads | Manual or Friday at 05:17 |
| **Bench / Soak** (`bench-soak.yml`) | Long-running workload for each broker domain | Manual or the first of each month at 09:17 |
| **Qualify / Cloud Recovery** (`qualification-cloud-recovery.yml`) | Explicit candidate-image recovery acceptance | Manual |
| **Bench / Runner** (`bench-run.yml`) | Shared execution for every bench workflow | Reusable |

Tiers 1–3 run one job per package and Tier 4 Gates runs one job per domain. Each job
builds its package once and runs its benches in sequence. Endurance and Soak
run one job per workload because each workload lasts the full profile duration.

Manual benchmark runs default to `standard`. Use `smoke`, `standard`, or
`full` to select measurement intensity. Endurance and Soak use 60, 600, or
3,600 seconds respectively for duration-based workloads. Scheduled Tiers 1–3,
Gates, and Endurance runs use `standard`; scheduled Soak uses `full`.
Existing benchmark target and workload names remain valid.

For repeated measurements, run `gh workflow run bench-endurance.yml -f profile=lab`.
Each of the seven domain jobs runs two warmups and ten measured sweeps,
starting a fresh broker for each sweep. The 270-second budget covers 1, 2, 4,
8, 16, 32 and 64 active lanes. Stream, RPC, Notice and Lease also run 128
and 256 lanes. A lane is one client workload with one cycle in flight.
The report includes throughput, confidence intervals, latency bounds and
capacity rejections. Check the quality rating and rejection counts before
choosing a load. The raw phase reports include startup and recovery probes.
If RPC setup stalls for five seconds, the benchmark replaces that lane once
with fresh connections and a separate route before measurement. The raw report
lists replaced lane indices in `setup_replacements`. The replacement must pass
the same readiness probe within the original 60-second setup deadline.
The other Endurance profiles run one sweep and the six fixed Queue drains.

```sh
gh workflow run bench-gates.yml -f profile=smoke
```

Soak runs the seven single-domain workloads and a mixed local-disk
workload. The mixed workload fills and drains a bounded Queue backlog, commits
KV updates, replays committed Stream history, and checks Schedule deliveries
while the same broker is serving the load. After graceful shutdown and reopen,
it reads the existing KV values and Stream history, checks the IDs and payloads
of any best-effort Queue redeliveries, and verifies that the recovered Schedule
can fire. The short smoke run forces a due scan to exercise delivery without waiting for a
wall-clock minute.

Targets requiring explicit setup:

- `stream_subscription_capacity` runs one paced Stream workload per process.
  For example, run `cargo bench -p fitz-e2e --bench stream_subscription_capacity --features benchkit -- common-mixed tcp 128 75`.
  The final two arguments set the commit count and arrival interval in milliseconds.
  Use the same settings when comparing brokers. The `churn` case measures
  charged registration bytes and live heap after each drained cycle.
- `tier5_cloud_catalog`: use `cargo bench -p fitz-e2e --bench tier5_cloud_catalog` with an
  immutable `FITZ_TEST_IMAGE`, a loopback S3-compatible provider, and disposable
  provider state. See [the workload contract](cloud-catalog-pressure.md).
- `queue_pressure`: use `cargo bench -p fitz-e2e --bench queue_pressure` with an explicit
  resource envelope.
- `queue_drain_latency`: use `cargo bench -p fitz-e2e --bench queue_drain_latency` with an
  explicit invocation and finite reserve and acknowledgement workload.
- `tier2_subsystem_schedule_burst` and `tier2_subsystem_schedule_scale`: run
  `cargo bench -p fitz-schedule --bench tier2_subsystem_schedule_burst`. No
  workflow runs these two. See [Schedule benchmarks](#schedule-benchmarks).
- `schedule_pressure`: use `cargo bench -p fitz-e2e --bench schedule_pressure` with an
  explicit resource envelope.
- `kv_pressure`: use `cargo bench -p fitz-e2e --bench kv_pressure` with an explicit
  resource envelope.
- `lease_pressure`: use `cargo bench -p fitz-e2e --bench lease_pressure` with an explicit
  resource envelope.

The `tier1_hotpath_message` target also compares Wire 2 and Wire 3 core-only
frame decoding, measures a small unknown extension, and scans a valid Wire 3
payload filled with zero-length unknown entries at both the minimum configured
frame limit and the 1 MiB default limit. It also measures validation of the
maximum representable CONNECT capability list, plus construction and framing
of a default-limit extension payload with an explicit allocation budget.

## Schedule benchmarks

A due scan claims at most 32 schedules, however many are due. The
`tier2_subsystem_schedule_scan` target and the `claim_due` and `ack_claims`
workloads of `tier2_subsystem_schedule_fire` therefore report the cost per claim
or acknowledgement that they performed. Until 0.5.4 they divided by the number
of schedules in the family or the number that were due, which made a claim look
up to 31 times cheaper. Do not compare results across that change.

- `tier2_subsystem_schedule_burst` makes 1,000, 10,000 and 100,000 schedules due
  at once and scans at the production pace of one timer tick per 250 ms. It
  reports the time from the first notification to the last, and how many
  occurrences were not delivered within a minute, which is when every-minute
  schedules start to skip. A broker limited to one batch per tick fires 128 a
  second: 1,000 schedules then take 8 seconds, and 2,320 of 10,000 are not
  delivered. It also measures disconnects while many single-delivery schedules
  keep a round-robin position.
- `tier2_subsystem_schedule_scale` measures single creates and cancels, startup
  with and without overdue schedules, and live heap per schedule, in families of
  up to 100,000 schedules. A cost that grows with the family shows as a lower
  rate at the larger sizes.
