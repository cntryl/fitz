## Deployment Guidance

Fitz exposes the data plane, admin UI, and probes from the HTTP listener. Raw
Prometheus metrics use the separate `FITZ_METRICS_BIND_ADDR` /
`FITZ_METRICS_PORT` listener. The TCP listener remains separate when enabled.

Recommended unauthenticated probes:

- `/livez`: process liveness and restart decisions.
- `/targetz`: scheduling/orchestration health for a non-serving standby.
- `/startupz`: startup completion.
- `/healthz`: strict data-plane traffic admission.
- `/readyz`: strict native readiness.

Authenticated surfaces:

- `/api/v1/*`
- unsafe admin mutations

The dedicated Prometheus listener exposes `GET /metrics` and the same probe
routes. It has no admin session or mutation routes. Point probes at this
listener to isolate them from main HTTP listener connection load, and restrict
access to its unauthenticated port.

## Single-Active Handoff

`/targetz` is only a scheduling or orchestration signal for a controller that can
observe a waiting replacement without routing customer traffic to it. Never use
`/targetz` as the health check for the customer-facing ALB target group: it may
return `200` while `/healthz` and `/readyz` return `503`, and the task still
rejects WebSocket upgrades and TCP sessions.

A standard ECS rolling deployment with one customer target group cannot provide
zero-downtime single-writer handoff. If that target group checks `/healthz`, the
replacement cannot become healthy before the old writer releases the lease. If
it checks `/targetz`, the ALB can route customer traffic to a standby that cannot
serve it.

Use one of these deployment patterns:

1. Keep the standby outside the customer target group and use a separate controller to observe `/targetz`, drain the old writer, wait for `/healthz` on the replacement, and only then register or route traffic to it.
2. Use blue-green target groups or a custom ECS lifecycle controller that keeps the replacement off the production route until the old writer drains, the replacement acquires the lease, and `/healthz` succeeds.
3. As the simple fallback, use a stop-first ECS deployment, accept the resulting downtime, and start or admit the replacement only after the old task exits.

In every pattern, use `/healthz` for customer traffic admission, configure the
external deregistration delay close to `FITZ_DRAIN_GRACE_SECONDS`, use 90 seconds
as the termination-grace baseline with the default 25-second drain grace, then
increase it for peak session cleanup, domain teardown, and storage/provider
latency. Run a smoke check after strict readiness succeeds.

## Platform Configuration

These rules apply to Kubernetes, EKS, AKS, Azure Container Apps (ACA),
AWS ECS/EC2, ECS on Fargate, and other container orchestrators:

- Give one deployment one Midge generation:
  `FITZ_STORAGE_WRITER_GENERATION=<monotonically-higher-value>`.
- Give every replica or task in that deployment the same generation.
- Give every process a unique `FITZ_STORAGE_CACHE_PATH`.
- Use the same storage mode, namespace/prefix, provider, route-family allowlist,
  and Fitz release compatibility set for the incumbent and replacement.
- Keep `/healthz` and `/readyz` off standby traffic until the replacement holds
  the writer lease.
- Keep `/targetz` on an internal control path only.
- Use `/livez` for liveness and restart decisions.
- Set the platform stop timeout above `FITZ_DRAIN_GRACE_SECONDS`.

The detailed topology and probe examples are in
[Planned Maintenance](../../operations/operations-runbook.md#planned-maintenance).

### Kubernetes, EKS, and AKS

Use separate active and standby Deployments or a blue-green Deployment. The
production Service or Ingress must select only the active Deployment. The
standby can have a private Service or no customer-facing Service; it is observed
by a controller through `/targetz`. Kubernetes readiness should use `/healthz`.
Set `terminationGracePeriodSeconds` to at least 90 seconds and send SIGTERM.

Do not scale the active and standby Pods behind the same production Service
and assume the readiness probe alone prevents customer traffic. The standby
must be admitted to the production endpoint only after `/healthz` becomes `200`.

### Azure Container Apps

Keep a replacement revision at zero ingress traffic while a controller observes
`/targetz`. Drain the old revision, wait for strict `/healthz` or `/readyz` on
the replacement, and only then shift revision traffic. Configure `/livez`,
`/startupz`, and `/healthz` separately. For a stop-first deployment, terminate
the old revision and accept downtime before starting the replacement.

The configured generation must increase for every replacement revision,
including an older-image rollback. ACA revision labels or traffic weights do
not replace the Midge generation.

### AWS ECS on EC2 or Fargate

Use separate standby and production target groups or an external controller.
Do not use `/targetz` as an ALB health check. Configure `/healthz` on the
production target group, set deregistration delay close to
`FITZ_DRAIN_GRACE_SECONDS`, and give ECS enough stop grace time to SIGTERM Fitz.
A standard one-target-group ECS rolling deployment cannot wait for the old
writer and preserve zero downtime.

Expected writer-lease contention keeps the replacement alive indefinitely with
capped exponential backoff. SIGTERM and authenticated runtime drain requests
use graceful drain on an active broker: they start the configured grace period
and then continue automatically through session, listener, domain, and Midge
shutdown. Ctrl-C and fatal actor or active writer-lease-health failures skip the
drain delay and begin cleanup immediately. A standby has no active data-plane
sessions, so every shutdown trigger skips the active-broker drain delay.

The 90-second value is a baseline, not a shutdown upper bound. Fitz completes
session cleanup and domain joins before releasing storage, and joins an
in-flight Midge open or recovery attempt so a detached blocking task cannot
acquire the writer lease later. Slow session/domain teardown or backend/provider
latency can extend shutdown beyond that baseline.

After the broker becomes active, Fitz monitors Midge writer-lease health. A
renewal-health failure withdraws orchestration health and strict readiness and
terminates the broker through the fatal shutdown path; Fitz does not continue
serving or silently reacquire ownership in process.

## Route Handling

The admin router should keep probe, metrics, SPA, WebSocket, and API paths separate:

- `/` and `/assets/*`: SPA assets.
- `/ws`: WebSocket upgrade.
- `/livez`, `/targetz`, `/startupz`, `/healthz`, `/readyz`: public probes.
- `FITZ_METRICS_BIND_ADDR:FITZ_METRICS_PORT/metrics`: unauthenticated Prometheus scrape endpoint.
- `/api/v1/{family}/metrics`: authenticated structured metrics.
- `/api/v1/*`: authenticated admin API.

Do not use observability or admin read models to define domain behavior. They describe runtime state; the domain contracts remain in [../../development/domain-boundaries-spec.md](../../development/domain-boundaries-spec.md).
