# Operations Runbook

This runbook covers Fitz startup, observation, replacement, drain, backup,
and rollback. Operators validate these procedures in their own environment.

## Startup Procedure

1. Verify config and secrets are present. Use [auth-browser-deployment.md](auth-browser-deployment.md) for the auth/browser perimeter baseline and [cloud-setup.md](cloud-setup.md) for storage configuration.
2. Start Fitz and wait for `/startupz` plus `/healthz` or `/readyz` before sending data-plane traffic.
3. Use `/targetz` only through a scheduling/orchestration path that can observe a lease-waiting standby without routing customer traffic to it. Never use it for the customer-facing ALB target-group health check.
4. Confirm Prometheus ingestion from the dedicated `FITZ_METRICS_BIND_ADDR:FITZ_METRICS_PORT/metrics` listener; use `/api/v1/{family}/metrics` for authenticated operator JSON.
5. Validate one authenticated client round trip on `/ws`.

Keep the host clock synchronized. Schedule fire times come from it, and a start
with a wrong clock stores wrong ones. After correcting a clock that ran more
than five minutes ahead, restart the broker: the start moves such fire times
back and logs how many. A running broker does not do this by itself, so until
the restart those schedules stay silent.

## Steady-State Signals

- No sustained growth in delivery failures.
- `fitz_router_backpressure_total` and `fitz_router_high_lane_backpressure_total` stay flat. Increases mean a full inbound lane refused deliveries.
- `fitz_queue_messages_pending` remains bounded.
- Authentication failures remain near expected baseline.
- Queue persistence is always best effort; producers can regenerate lost work and consumers tolerate redelivery after lost ACKs.
- `fitz_queue_fast_flush_failures_total` stays flat. Any sustained increase means Queue background persistence is failing; check disk space and storage health. The flush interval does not guarantee a maximum loss window.
- `fitz_queue_l0_admission_retries_total` stays low. It counts commits of Queue ENQUEUE, RESERVE, ACK, and NACK requests that Midge rejected before WAL submission for a missing L0 slot and that the actor restaged inside the same 30-second admission budget. A sustained rate means Queue writes are encountering L0 admission pressure; check storage health and compaction progress.
- `fitz_queue_admission_budget_exhausted_total` stays flat. It counts commits of Queue ENQUEUE, RESERVE, ACK, and NACK requests that failed because the shared 30-second storage-admission budget ran out while Midge was still stalled or still rejecting the write for a missing L0 slot. Clients received an error for those operations, except for a RESERVE that could not move its first message to the dead letters: it answered without messages. Treat any increase as storage saturation.
- `fitz_kv_inventory_estimate_update_failures_total` stays flat. Increases mean admin KV estimates are being repaired by rescan; user data is unaffected.
- Active Midge writer-lease health remains healthy. Fitz withdraws orchestration health and readiness and terminates if lease renewal health is lost; investigate the provider and replacement event rather than expecting in-process reacquisition.

See [observability.md](observability.md) for instrumentation details.

## Incident Response

1. Classify issue: auth, routing, storage, transport, or domain behavior.
2. Check probes and key counters first.
3. If impact is isolated to one realm, apply realm-scoped mitigation.
4. If impact is global, reduce load and start controlled rollback.
5. Record timeline and root cause data for postmortem.

## Repair Damaged Schedule Definitions

The broker does not start while a stored Schedule definition has no body row:

```text
missing schedule body row for persisted definition: schedule://acme/jobs/nightly/run
```

Brokers up to 0.5.4 could lose that row when a client cancelled a route with
an extra leading slash, or when a cancel timed out and was applied late. The row
held the cron expression and the payload, so the schedule cannot be restored.
Remove it and create it again.

1. Stop the broker, and keep it stopped. In Kubernetes, scale the workload to
   zero so that the failing broker does not restart. Take a backup if you want
   to keep the damaged store.
2. Run the broker's image or binary with the same `FITZ_*` environment, storage
   volume and credentials, and the argument `repair-schedules`:

   ```sh
   fitz repair-schedules
   ```

   This lists the damaged definitions of every configured route family with
   their last fire and number of executions. It changes no schedule. Check that
   the number of definitions with a body is what you expect, which shows that the
   command opened the right store.
3. Keep the list, then remove the definitions:

   ```sh
   fitz repair-schedules --apply
   ```

   This prints the same list and a `removed:` line for each definition once its
   removal is durable. It checks again that the body is missing before it
   removes a definition, and does not touch any that has one. If it fails
   partway, run it again.

   `outcome unknown:` means that storage did not confirm the removal of that
   route, so it may or may not have happened. The command stops there with an
   error. Run it again: if it no longer lists the route, the definition was
   removed. Keep the route on your list of schedules to create again.
4. Start the broker, and have the owners of the listed routes create their
   schedules again.

The command needs the storage writer lease. While another broker holds it, the
command waits and logs a warning; it never takes the lease over, even when a
writer generation is configured. An occurrence of a removed definition that was
already due when the broker stopped is still delivered once after the start.
Rows that cannot be decoded are not repaired: the command stops with an error
that names the problem, and the store has to be restored from a backup. The
command looks for missing bodies only. The broker checks the rest when it starts,
for example that it can parse every stored cron expression.

## Planned Maintenance

For single-active replacement, first choose a deployment topology. A standard
one-target-group ECS rolling deployment cannot provide zero-downtime handoff:
`/healthz` keeps the standby out of traffic but cannot succeed while the old
writer holds the lease, while `/targetz` would make ALB route traffic to a task
whose data plane is closed.

### Configure Writer Handoff

Writer handoff is opt-in and uses a deployment-assigned monotonic generation:

```sh
FITZ_STORAGE_WRITER_GENERATION=17
FITZ_STORAGE_WRITER_DRAIN_GRACE_MS=250
```

The controller must use a strictly higher generation for every replacement,
including a rollback to an older Fitz image. For example, use generation `18`
for the replacement of generation `17`, and generation `19` for the next
replacement. Do not derive the value from an image tag, Pod name, task ID,
revision name, or replica index; those values do not provide a stable
monotonic sequence. Fitz does not assign or persist generations.

Configure the generation at the deployment level so every replica in that
deployment has the same value. The first migration from a legacy Midge writer
must stop the legacy writer cleanly, then start Fitz with the first configured
generation. `FITZ_STORAGE_WRITER_DRAIN_GRACE_MS` is optional and controls only
Midge transaction draining. It is separate from `FITZ_DRAIN_GRACE_SECS`,
which controls Fitz session and broker draining.

The same shared storage namespace and prefix must be used by the incumbent and
replacement. Give each process a unique `FITZ_STORAGE_CACHE_PATH`. Do not enable
handoff for `FITZ_STORAGE_MODE=memory`; memory storage cannot be shared across
processes.

### Platform Deployment Patterns

The platform may start the replacement, but the platform or a separate
controller must keep customer traffic away until the replacement is strict-ready.
Use `/livez` for liveness, `/startupz` for startup observation, `/targetz` for
standby scheduling observation, and `/healthz` or `/readyz` for traffic
admission.

#### Kubernetes, EKS, and AKS

Use a separate controller/standby Deployment or a blue-green Deployment rather
than relying on a standard single-Service rolling update. The standby must not
be selected by the production Service or Ingress until `/healthz` returns `200`.
The active and standby Deployments can use the same shared storage namespace and
cache configuration, but each Pod needs its own cache path.

Configure the active and standby Pods with:

```yaml
env:
  - name: FITZ_STORAGE_WRITER_GENERATION
    value: "18"
  - name: FITZ_STORAGE_WRITER_DRAIN_GRACE_MS
    value: "250"
  - name: FITZ_DRAIN_GRACE_SECS
    value: "25"
  - name: FITZ_STORAGE_LEASE_TTL_SECS
    value: "30"

livenessProbe:
  httpGet:
    path: /livez
    port: http
  initialDelaySeconds: 5
  periodSeconds: 5

startupProbe:
  httpGet:
    path: /startupz
    port: http
  failureThreshold: 180
  periodSeconds: 1

readinessProbe:
  httpGet:
    path: /healthz
    port: http
  periodSeconds: 2
```

Do not use `/targetz` as the production Service readiness probe. A Pod can be
eligible for orchestration while its data plane is not ready. For the standby,
keep it on a separate private Service or without a customer-facing Service
selector, and let the controller poll `/targetz` and `/healthz` directly.

Set `terminationGracePeriodSeconds` to at least `90` with the default
`FITZ_DRAIN_GRACE_SECS=25`, and increase it for observed session cleanup,
domain teardown, and provider latency. Send SIGTERM normally; do not configure
a `preStop` hook that waits longer than the Pod termination budget.

For a simple Kubernetes fallback, reduce the deployment to one active Pod,
allow existing sessions to drain, wait for the old Pod to terminate, and start
the replacement afterward. This is a stop-first deployment and accepts downtime.
Do not scale a standard Deployment above one active writer for the same storage
namespace; Kubernetes selectors and pod count do not establish the Fitz writer
lease ordering.

#### Azure Container Apps

Create a new ACA revision or revision environment, keep its ingress traffic
weight at zero, and use a separate controller or revision endpoint to observe
`/targetz`. Use the same storage namespace/prefix and a different cache path for
the replacement. Do not configure ACA to expose the standby directly through the
production ingress.

Configure `/livez` as liveness, `/startupz` as startup, and `/healthz` or
`/readyz` as the traffic readiness signal. When the old revision is drained:

1. Drain the old revision with `POST /api/v1/runtime/drain` or allow SIGTERM
   to start its configured drain.
2. Wait for the old `/livez` to remain `200` but `/targetz`, `/healthz`, and
   `/readyz` to return `503`.
3. Wait for the replacement `/healthz` or `/readyz` to return `200`.
4. Shift the ingress traffic weight to the replacement.
5. Run a smoke check and then deallocate or scale down the old revision.

Use ACA revision labels or traffic weights only for cutover; they must not
replace `/healthz` or the monotonic generation. Preserve the old revision and
generation history long enough for rollback. Rollbacks must use a generation
higher than the current generation, not the old generation value.

For a stop-first ACA deployment, terminate the old revision before creating or
admitting the replacement and accept the resulting downtime.

#### AWS ECS on EC2 or Fargate

Keep the replacement outside the production target group. A standard one-service,
one-target-group ECS rolling deployment does not provide zero-downtime
single-writer handoff; ECS may route a task that is still waiting for the Midge
lease.

Prefer one of these patterns:

1. A separate standby ECS task outside the production target group, controlled
   by a deployment Lambda, Step Functions workflow, or another operator. The
   controller observes `/targetz`, drains the incumbent, waits for
   `/healthz` on the replacement, then registers it with the production target
   group.
2. ECS blue/green with CodeDeploy or an equivalent controller using separate
   target groups. Keep the replacement green task out of production until
   strict readiness succeeds, shift traffic, and drain the blue task.
3. Stop-first ECS deployment. Stop and drain the incumbent, accept downtime,
   and start the replacement after the writer lease is released.

Do not use `/targetz` as the ALB target health check. Configure the ALB target
group for `/healthz` and set deregistration delay close to
`FITZ_DRAIN_GRACE_SECS`. Configure ECS stop timeout and container stop grace
period above the measured broker shutdown time; use 90 seconds as the baseline
with the default drain settings. The ECS task stop sequence should send SIGTERM
and allow Fitz to run its drain.

The standby task remains live while lease contention is retried. Do not put
`/healthz`, `/startupz`, or `/readyz` in ECS container health-check liveness;
those endpoints intentionally return `503` while a standby waits for ownership.
Use `/livez` for process liveness.

For a zero-downtime-capable custom handoff:

1. Start the replacement outside the customer-facing target group, or in a blue-green target group that is not yet on the production route.
2. Let a separate controller observe `/targetz`. Expected writer-lease contention retries indefinitely with capped exponential backoff.
3. Deregister and drain the old writer with `POST /api/v1/runtime/drain` from an authenticated same-origin admin client, or have the orchestrator send SIGTERM.
4. Confirm `/targetz`, `/healthz`, and `/readyz` on the old process return `503` while `/livez` remains `200`.
5. Allow the configured drain grace to complete and the old process to release the Midge writer lease.
6. Wait for `/healthz` or `/readyz` on the replacement to return `200`, then register it or shift the production route and run smoke checks.

Use `/healthz`, never `/targetz`, as the customer-facing ALB target-group health
check. Set the external deregistration delay close to
`FITZ_DRAIN_GRACE_SECS`. Use 90 seconds as the process-termination-grace
baseline with the default 25-second drain grace, then increase it for the
measured peak session cleanup, domain teardown, and configured storage backend
and provider.

If separate standby orchestration or blue-green/custom lifecycle control is not
available, use a stop-first ECS deployment: stop and drain the old task, accept
the resulting downtime, and start or admit the replacement only after the old
writer exits.

A standby waiting for the writer lease remains live until it acquires ownership
or receives Ctrl-C, SIGTERM, an authenticated runtime drain request, or a fatal
shutdown request. Shutdown while waiting cancels the backoff and closes the
early HTTP and metrics listeners without waiting the active-broker drain grace.
An in-flight Midge open or recovery attempt is always joined before exit so it
cannot acquire the lease later from a detached blocking task. Midge does not
cooperatively cancel that operation, so shutdown may take the backend or
provider's worst-case time and can exceed the 90-second baseline.

Shutdown modes are intentionally different:

- SIGTERM and `POST /api/v1/runtime/drain` gracefully withdraw traffic, wait `FITZ_DRAIN_GRACE_SECS` after full startup, and then clean up sessions, listeners, domains, and Midge.
- Ctrl-C and fatal actor or active writer-lease-health failures skip the drain delay and begin the same explicit cleanup immediately.

During active service, when Midge reports a lease-renewal health failure, Fitz
withdraws `/targetz`, `/healthz`, and `/readyz` and terminates through the fatal
path. Do not wait for a second signal and do not expect that process to reacquire
the lease; verify that the orchestrator starts or promotes a healthy replacement.

Provider-backed cloud renewal has an independent monotonic deadline in Midge,
and malformed lease expiration fails closed as indeterminate. The storage
writer lease TTL defaults to 30 seconds and is configured with
`FITZ_STORAGE_LEASE_TTL_SECS`; Midge renews at one third of that value. A longer
TTL reduces provider coordination requests but delays takeover after a crash or
failed release. Successful graceful shutdown conditionally expires the lease
immediately.

## S3 Backup and Point-in-Time Recovery

For a Fitz deployment on AWS S3, keep S3 bucket versioning enabled and use AWS
Backup to create restorable recovery points for the bucket containing Midge.
Versioning alone provides object-version protection and makes overwrites and
deletes reversible; it does not replace a tested AWS Backup recovery plan.
AWS Backup also captures delete markers and earlier object versions, which makes
it suitable for a complete database recovery boundary.

Qualify the procedure with the deployed Fitz image and embedded Midge version.
For applications that span multiple Fitz deployments or other datastores,
coordinate and verify the application recovery point across them. See the
[Midge backup guide](https://github.com/cntryl/midge/blob/main/docs/user-guides/backup-and-restore.md)
for the database storage requirements.

S3 versioning does not require stopping Fitz once versioning is enabled and
has propagated. Midge is designed to use provider object version identity
where needed and can tolerate object replacement. Do not disable versioning
because Midge needs the versions of its table files, and it also protects WAL history and writer-authority objects from
accidental deletion or lifecycle mistakes.

### Configure backup

1. Enable S3 Versioning before Fitz first writes to the bucket. If versioning
   is newly enabled, follow AWS's propagation guidance and verify object
   versioning behavior before starting Fitz. There is no Fitz-specific writer
   pause after versioning is operational.
2. Apply lifecycle rules only to noncurrent versions. Keep all current Midge
   objects, including the roots, manifests, WAL history, SST/WAL objects, and writer lease or
   authority markers. Retain noncurrent versions long enough to cover the AWS
   Backup and recovery window; a practical starting point is seven days.
   Retention can depend on WAL churn and backup cadence; monitor Midge object
   counts and S3 storage cost rather than applying a blanket expiration to all
   objects. Never expire delete markers, or the entire noncurrent-object set,
   without an explicitly qualified Midge recovery policy.
3. Assign the bucket to one AWS Backup continuous backup rule with **7 days**
   of retention. Enable the bucket's Amazon EventBridge notifications. Add
   daily snapshots in the same vault if you need dated recovery points beyond
   that window. Source lifecycle and vault retention are separate settings.
   [AWS S3 backup types](https://docs.aws.amazon.com/aws-backup/latest/devguide/s3-backups.html#s3-backup-types-comparison)
4. Configure [backup alerts](#backup-alerts) when you enable the plan.

### Versioning recovery choices

Use one of these recovery methods deliberately:

| Method | Use | Limitation |
| --- | --- | --- |
| Restore an object version manually | Revert an accidental single-object overwrite or delete during an incident. | It does not select a consistent database-wide recovery point and can mix manifest, WAL, SST, and authority state. |
| AWS Backup continuous recovery point | Select a UTC timestamp within the continuous window for database point-in-time recovery. | AWS may have approximately 15 minutes of lag at the newest edge and continuous backup may fall back to snapshots. |
| AWS Backup daily or dated snapshot | Reproduce a named recovery point for longer-retention rollback or disaster recovery. | A failed or delayed snapshot may leave the latest usable point more than one day old. |
| Cross-account or cross-Region AWS Backup copy | Recover to a separate account or Region. | Continuous recovery points can become dated snapshots after copy. Verify the exact recovery boundary. |

For a Fitz database, do not choose object versions independently by bucket
listing or restore only the latest versions into the live bucket. That can
produce an inconsistent WAL/manifest/SST set. Prefer AWS Backup restoring the
whole bucket into a new, empty, versioned bucket. This also keeps the original
bucket and live writer isolated.

S3 native object versions can still be useful for diagnosis or narrowly scoped
damage. If an operator restores a lease or manifest object manually, stop Fitz,
restore the matching versions of the required database objects, validate the
bucket as an isolated recovery, and start with an empty local cache. Do not
restore individual versions into the production bucket while Midge is running.

### Backup alerts

Send vault notifications to a standard SNS topic subscribed by the on-call team.
Use a topic in the vault's account and Region, allow `backup.amazonaws.com`
to publish to it, and confirm the subscription. For an encrypted topic,
also configure the KMS permissions required for AWS Backup to publish.
In the vault's account and Region, set `BACKUP_VAULT` and
`BACKUP_ALERT_TOPIC_ARN`. Check the existing configuration and preserve any
events other operators already use. [AWS Backup notifications](https://docs.aws.amazon.com/aws-backup/latest/devguide/backup-notifications.html)

```sh
aws backup get-backup-vault-notifications --backup-vault-name "$BACKUP_VAULT"

aws backup put-backup-vault-notifications \
  --backup-vault-name "$BACKUP_VAULT" \
  --sns-topic-arn "$BACKUP_ALERT_TOPIC_ARN" \
  --backup-vault-events BACKUP_JOB_FAILED BACKUP_JOB_EXPIRED \
    CONTINUOUS_BACKUP_INTERRUPTED RESTORE_JOB_FAILED \
    S3_BACKUP_OBJECT_FAILED S3_RESTORE_OBJECT_FAILED
```

Test delivery to the on-call subscriber, then verify AWS Backup event delivery
with an isolated test job. Group object-level failures by job ID so one
incomplete restore produces one incident. Review jobs that finish with issues
as well as failed jobs. In the AWS Backup API, a backup shown as **Completed with
issues** has state `COMPLETED` with a `MessageCategory` other than `SUCCESS`.
In a shared vault, use bucket-scoped job queries so another bucket's success
cannot conceal missing Fitz backups. [AWS Backup job API](https://docs.aws.amazon.com/aws-backup/latest/APIReference/API_ListBackupJobs.html)

Check freshness independently of event delivery. Use the protected S3
resource in AWS Backup. Open the continuous recovery point's restore
dialog to check its available time range without submitting a restore.
Use the following thresholds as examples and set alerts based on your
recovery objectives. [Reading the restore window](https://docs.aws.amazon.com/aws-backup/latest/devguide/point-in-time-recovery-restoring.html)

| Signal | Example trigger and response |
| --- | --- |
| Continuous coverage | Page if the continuous point is missing or stopped after initial setup. Warn if the latest restorable time falls more than 30 minutes behind and page at 60 minutes. Check the bucket's EventBridge notifications, permissions, and whether AWS has fallen back to snapshots. |
| Daily snapshot freshness | Alert when the last successful snapshot is older than the daily interval plus your expected scheduling and completion delay, for example 26 hours with two hours of slack. Use the recorded recovery point time and check for expired or failed jobs. |
| Restore verification | Run the [recovery drill](#verify-a-recovery-point) before relying on the plan, after changes to the deployed image or backup configuration, and on a regular schedule such as monthly. Alert on a missed drill, failed data checks, or recovery that exceeds the time objective. A completed AWS restore job still needs Fitz data checks. |

Review the oldest restorable time as the seven-day window fills. Record the
bucket, recovery point ARN, latest restorable time, and job error in any
backup incident. AWS documents about 15 minutes of lag at the newest end
of the S3 continuous restore window. [AWS point-in-time recovery](https://docs.aws.amazon.com/aws-backup/latest/devguide/point-in-time-recovery.html)

### Verify a recovery point

1. For a drill, commit a known KV value with sync durability. Record a UTC
   restore time after Fitz acknowledges the commit. Submit a second sync
   commit for a different key after that time. Wait for the selected time to
   enter the available recovery window.
2. Restore the selected point into a new, empty, versioned bucket. Use the
   entire bucket and the latest object version at that point. Inspect the job
   details for skipped or failed objects. Provision the target's access,
   encryption, and lifecycle settings before opening it. [AWS S3 restore](https://docs.aws.amazon.com/aws-backup/latest/devguide/restoring-s3.html)
3. Run an isolated Fitz task with the same image and route-family configuration.
   Set `FITZ_STORAGE_BUCKET` to the target bucket, keep the original
   `FITZ_STORAGE_PREFIX`, and set `FITZ_STORAGE_CACHE_PATH` to an empty
   directory. Keep production traffic and workers disconnected.
4. Wait for `/readyz` or `/healthz`. Read both test keys through Fitz. The first
   value must be present and the second absent. Check representative state in
   each persistent domain you use. Readiness alone can succeed against an
   empty prefix. Record the recovery point and selected timestamp, the
   recovered values, and the elapsed time to verified readiness.

### Resume service

Drain and stop the original writer before routing production traffic to the
restored task. The two buckets have independent writer leases. Reconnect
clients and resume workers after checking the effects of rollback.

| Domain | Operator check |
| --- | --- |
| KV | Verify the expected values and have clients reopen transactions and watches. |
| Stream | Reconcile client-owned checkpoints with the restored history before resuming readers. A checkpoint can refer to events beyond the restored tail. |
| Queue | Reconcile accepted work and acknowledgements with the producer or consumer record. Queue uses best-effort persistence, and restored messages can redeliver. |
| Schedule | Reconcile pending claims with actions already performed outside Fitz before reconnecting subscribers. |

See [recovery internals](../development/recovery-internals.md) for live session
ownership and each domain's startup behavior. After the restored broker accepts
writes, returning to the original bucket requires reconciling those writes.

## Emergency Rollback

1. Stop rollout immediately.
2. Revert to the last known-good image and configuration.
3. If the rollback follows storage damage or a provider-side recovery, restore
   the matching whole-bucket recovery point and broker/image set. Do not restore
   individual S3 object versions into the live bucket.
4. Replay validation from the startup procedure.
5. Keep elevated monitoring for one full traffic cycle.
