# Cloud Storage Setup

This guide defines category-level setup for blob/object-backed Fitz storage.

## Storage Contract

`FITZ_STORAGE_MODE` accepts:

- `memory`: ephemeral in-process storage.
- `local`: local disk storage using `FITZ_STORAGE_PATH`.
- `cloud`: blob/object-backed storage using `FITZ_STORAGE_PROVIDER`.

Legacy storage-mode aliases are rejected. Use `FITZ_STORAGE_MODE=cloud` plus an explicit provider identifier.

Cloud mode uses a local cache plus provider storage. `FITZ_STORAGE_PATH` is only for local disk storage; cloud mode reads `FITZ_STORAGE_CACHE_PATH` and defaults it to `./.fitz-cloud-cache`.

## Container Deployment and Explicit Sharding

Cloud persistence separates committed durable state from the broker process.
The deployment model maps cleanly onto container orchestrators such as
Kubernetes, AWS Fargate, or Azure Container Apps. Let the orchestrator replace a
failed process. The replacement opens the same storage namespace, recovers its
storage writer lease, validates or preloads persisted domains, and becomes ready
only after recovery completes. Keep customer traffic gated on `/healthz` or
`/readyz` until that handoff completes. Live sessions are not restored; clients
reconnect and rebuild their session-owned state.

Scale out by explicitly assigning independent workloads or partitions to
separate Fitz deployments. Give each shard its own storage namespace/prefix and
its own local cache path, and route each workload consistently to its owner.
Fitz does not coordinate shard ownership across processes. `RouteFamily` is an
isolation boundary inside a broker deployment, not a cross-process shard map.

This keeps the normal deployment to one active writer per namespace and avoids
requiring cluster coordination for workloads that do not need it. It also means
process replacement is not zero-downtime failover: after an ungraceful failure,
the replacement must wait for the storage lease to expire before taking
ownership. The lease timing is described below.

## Required Shape

Set these values for cloud mode:

```sh
FITZ_STORAGE_MODE=cloud
FITZ_STORAGE_PROVIDER=<provider-identifier>
FITZ_STORAGE_PREFIX=<environment-prefix>
FITZ_STORAGE_CACHE_PATH=/var/lib/fitz-cloud-cache
```

Then provide the namespace and credentials required by your selected blob/object provider. Fitz passes provider-native credential environment through to the storage engine rather than inventing a separate secret format.

Common Fitz keys:

- `FITZ_STORAGE_BUCKET`
- `FITZ_STORAGE_CONTAINER`
- `FITZ_STORAGE_ENDPOINT`
- `FITZ_STORAGE_REGION`
- `FITZ_STORAGE_NAMESPACE`
- `FITZ_STORAGE_FORCE_PATH_STYLE`

Use only the keys required by the selected provider. `FITZ_STORAGE_BUCKET` and `FITZ_STORAGE_CONTAINER` are intentionally separate because not every backend uses bucket terminology.

For an AWS S3 deployment, see
[S3 backup and point-in-time recovery](operations-runbook.md#s3-backup-and-point-in-time-recovery)
for backup configuration, restore verification, and broker cutover.
Object versioning is required for S3-compatible and Azure storage. Enable it
before first use, because Midge selects each table file by its version. Retain noncurrent versions for
the backup and recovery window, and use AWS Backup for timestamped
whole-bucket recovery points. Versioning protects replaced and deleted Midge
objects but does not by itself provide a consistent database-wide recovery
point. Do not restore selected object versions into a live bucket while Fitz
is running.

## Local Emulator Flow

Use one of the provider-specific profiles for local blob/object storage testing
against `sqrzl-emulator`. Each profile is self-contained, local-only, and keeps
the same loopback-bound auth/admin defaults as `compose.yml`.

```sh
docker compose -f compose.s3.yml up --build
docker compose -f compose.azure.yml up --build
docker compose -f compose.gcs.yml up --build
```

The profiles select `sqrzl-s3`, `sqrzl-azure`, and `sqrzl-gcs`, respectively.
They provision separate `fitz-auth` and `fitz-anon` namespaces in the emulator
and give each broker its own persistent local cache volume. The generic
`compose.cloud.yml` profile remains available for compatibility and supports
provider selection through `FITZ_SQRZL_PROVIDER`.

The GCS profile reaches readiness as it is. The emulator creates the namespaces
of the S3 and Azure profiles without object versioning, so their brokers exit
with `enable object versioning on its bucket or container` until you enable it.
Do not substitute the S3 provider in those profiles; that would test different
provider semantics.

Expect Fitz to reach readiness after storage startup and writer-lease acquisition. During startup handoff, `/targetz` can succeed before `/healthz` or `/readyz`; the data plane remains closed until strict readiness succeeds. Use `/targetz` only through a separate orchestration path, never as the customer-facing ALB target-group health check.

## Cloud Durability

`FITZ_STORAGE_CLOUD_DURABILITY` controls broker-selected durable cloud writes:

- `background`: default; local durable work is committed while provider upload continues in the background.
- `strict`: waits for provider acknowledgement for broker-selected durable cloud writes and request-level sync writes.

Any other value is rejected at startup.

## Storage Writer Lease

`FITZ_STORAGE_LEASE_TTL_SECS` configures the embedded Midge primary
storage-writer lease and defaults to `30`. Values below 30 seconds are rejected.
Midge renews the provider-backed lease at one third of the configured TTL, so
increasing the TTL reduces coordination requests while extending takeover time
after a crash or failed release. A graceful shutdown conditionally expires the
lease immediately; it does not wait for the TTL.

Schedule uses this policy for server-selected durable writes. KV and Stream
still honor client-selected buffered versus sync intent, translated to
cloud-compatible commits: buffered intent uses asynchronous cloud durability,
while sync intent always waits for CloudStrict, including in background mode.
Both KV and Stream require this explicit choice on COMMIT. Notice, RPC, and
Lease remain live or ephemeral as defined by their domain contracts.

Queue persistence is always best effort, independently of
`FITZ_STORAGE_CLOUD_DURABILITY`. Queue mutations skip the WAL and return after
local acceptance; they do not wait for local sync or provider acknowledgement.
`FITZ_QUEUE_WRITE_POLICY` is no longer a policy selector. Remove it from new
configurations; the legacy value `fast` is accepted, while `buffered` and
`strict` are rejected at startup rather than silently downgraded.

`FITZ_QUEUE_LOSS_WINDOW_MS` defaults to `100` and sets the target background
flush interval. It is not a durability deadline. Accepted enqueues, ACKs,
dead-letter transitions, replays, and purges can be lost on a crash before
persistence completes. Lost ACKs can cause redelivery. Producers must be able
to regenerate work, and consumers must tolerate duplicates.
A failed background flush is retried on the next interval and counted in
`fitz_queue_fast_flush_failures_total`; readiness is not withdrawn for flush
failures. Cloud recovery also depends on completed provider publication.
If a crash leaves only one side of a split Queue record, startup discards the
incomplete remnant with a best-effort mutation, invalidates its derived indexes,
logs the discarded message ID, and continues. Other malformed authoritative
state still fails startup. Repair may repeat after another crash.

## Operations Checklist

1. Set `FITZ_ROUTE_FAMILIES=1,2,...` as a contiguous allowlist before startup.
2. Give each broker process its own `FITZ_STORAGE_CACHE_PATH`. It must be new and empty for each planned handoff replacement.
3. Use a stable `FITZ_STORAGE_PREFIX` per environment, such as `dev`, `staging`, or `prod`.
4. Configure provider namespace, endpoint, region, and credentials outside the image.
5. Configure `/livez`, `/targetz`, `/startupz`, `/healthz`, and `/readyz` on the HTTP listener, plus `FITZ_METRICS_BIND_ADDR:FITZ_METRICS_PORT/metrics` for Prometheus before customer traffic.
6. For single-active handoff, keep a waiting task outside the customer traffic route while a separate controller observes `/targetz`; use `/healthz` for customer traffic admission. A standard one-target-group ECS rolling deployment cannot provide zero-downtime single-writer handoff.
7. On Kubernetes, EKS, AKS, or a similar orchestrator, use separate active and standby Deployments or blue-green routing; keep the standby outside the production Service/Ingress.
8. On Azure Container Apps, keep a replacement revision at zero ingress traffic until `/healthz` or `/readyz` succeeds.
9. On ECS on EC2 or Fargate, keep the standby outside the production target group or use blue-green target groups; never use `/targetz` as the ALB health check.

Configure `FITZ_STORAGE_WRITER_GENERATION` at deployment scope. Every
replacement, and every rollback to an older Fitz image, must receive a higher
generation than the process it replaces. `/targetz` reports the configured
generation and handoff state for a separate controller. It does not assign a
generation or control deployment traffic.

Endpoint details are in [../admin/admin-api.md](../admin/admin-api.md) and [observability.md](observability.md).
