# Environment Variables Reference

This is the canonical reference for environment variables read by Fitz runtime
code and repository-owned deployment files.

## Reading the Tables

- **Unset** means Fitz does not supply a value.
- Durations, sizes, and counts take whole numbers. Duration and size keys name
  their unit.
  For example, `FITZ_QUEUE_MESSAGE_TTL_DAYS=7` sets seven days and
  `FITZ_STORAGE_MEMORY_BUDGET_MIB=256` sets 256 MiB.
- Duration suffixes are `_DAYS`, `_SECS`, and `_MS` for days, seconds, and
  milliseconds. Size suffixes are `_KIB` (1,024 bytes) and `_MIB`
  (1,048,576 bytes). Fitz converts sizes at startup and uses exact bytes for
  quotas, metrics, and wire fields.
- CPU limits use millicores. Set `1000` for one CPU core.
- Settings marked as local-development are scoped to those repository examples.
- Provider-specific storage settings are read only when
  `FITZ_STORAGE_MODE=cloud`.
- Never put passwords, JWT secrets, or provider credentials directly in
  committed Compose files.

## Core Broker

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_AUTH_REQUIRED | true or false | true | Enables authenticated CONNECT JWT validation. When false, broker allows anonymous mode. |
| FITZ_HTTP_PORT | u16 port | 4090 | HTTP and WebSocket listener port. |
| FITZ_TCP_ENABLED | true or false | true | Enables the raw TCP listener. HTTP, admin routes, and WebSocket remain enabled regardless. |
| FITZ_TCP_PORT | u16 port | 4091 | Raw TCP listener port. |
| FITZ_MAX_MESSAGE_KIB | Integer KiB, 512 to 4194303 | 1024 | Largest wire message (15-byte header included) the broker accepts and frames. Advertised to every client in HELLO as `max_message_bytes`. The 512 KiB minimum leaves room to replay a 400 KiB Stream event with route and response metadata. An explicitly empty, malformed, or out-of-range value fails startup. Unset the key to use the default. |
| FITZ_BIND_ADDR | IP or hostname | 0.0.0.0 | Bind address for listeners. |
| FITZ_ASSUME_EXTERNAL_TLS | true or false | false | Confirms that a trusted external edge terminates TLS and enables TLS-dependent browser behavior such as HSTS. Fitz refuses to start with runtime auth or protected admin on a non-loopback bind unless this is true. Loopback development can leave it unset. |
| FITZ_ASSUME_LOCAL_LOOPBACK_EDGE | true or false | false | Confirms that a trusted local container edge publishes Fitz listeners only on host loopback. This allows authenticated local Compose without asserting TLS or enabling HSTS, and requires loopback WebSocket and admin origins. Never enable it outside local development. |
| FITZ_WS_ALLOWED_ORIGINS | Comma-separated exact browser origins, e.g. https://app.example.com | Local loopback origins for ports 3000 and 4090 | Browser WebSocket Origin allowlist. Values are HTTP origins, not wss URLs, and must not include a path, query, fragment, or trailing slash. Public browser deployments should set this to their exact SPA origins. |
| FITZ_DRAIN_GRACE_SECS | Positive integer seconds | 25 | Planned drain grace for an active broker after SIGTERM or an authenticated runtime drain request. During drain, `/targetz`, `/healthz`, and `/readyz` fail and new TCP/WebSocket sessions are rejected before active sessions are closed. Ctrl-C, fatal actor failure, active Midge writer-lease-health failure, and standby shutdown skip this delay. |
| FITZ_MAX_CONNECTIONS | Positive integer | 10000 | Maximum concurrent connections shared by the TCP and HTTP listeners. |
| FITZ_MAX_PENDING_CONNECTS | Positive integer | The smaller of 256 and `FITZ_MAX_CONNECTIONS` | Maximum concurrent TCP and WebSocket handshakes. HTTP sockets use a slot until their headers identify a non-upgrade request. Excess TCP sockets close promptly; WebSocket upgrades receive HTTP 503 with `Retry-After` when possible. |
| FITZ_DRAIN_CLOSE_REASON | Non-empty string | broker draining for redeploy | Server close reason recorded when planned drain shutdown closes active sessions. |
| FITZ_ROUTE_FAMILIES | Comma-separated u32 list, contiguous from 1 (example: 1,2,3) | 1 | Provisioned route-family allowlist accepted after identity resolution. |
| FITZ_ROUTE_FAMILY_MAP | Comma-separated identity=family mappings | Empty | Maps verified identity claim values to provisioned route-family numbers. Required when generic JWT authentication is enabled. |
| FITZ_ROUTE_FAMILY_CLAIM | JWT claim key | tid | Default identity claim key used for route-family resolution. |
| FITZ_MIN_MEMORY_MIB | Nonnegative integer MiB | 128 | Startup preflight minimum cgroup memory threshold. Set 0 to bypass memory-limit check. |

Use 90 seconds as the external process-termination-grace baseline with the
default drain grace, then increase it for peak session cleanup, domain teardown,
and the configured storage backend and provider's measured worst case. This is
not a hard upper bound: Fitz joins in-flight work before releasing storage, and
Midge does not cooperatively cancel open or recovery.

## JWT Verification

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_WORKLOAD_IDENTITY_TRUST_FILE | JSON file path | Unset | Enables AWS, Azure, Google Cloud, and Kubernetes workload CONNECT. See [workload identity](workload-identity.md). |
| FITZ_WORKLOAD_PROVIDER | aws, azure, or google | Unset | Enables flat single-provider workload trust. See [environment setup](workload-identity.md#single-provider-environment-setup). |
| FITZ_WORKLOAD_AUDIENCE | String | Unset | Expected audience for the flat provider. |
| FITZ_WORKLOAD_SUBJECT | String | Unset | Exact workload identity, or `*` for the configured AWS account or Azure tenant. |
| FITZ_WORKLOAD_PERMISSIONS | Comma-separated permissions | Unset | Shared permissions for admitted workloads. |
| FITZ_WORKLOAD_ROUTE_FAMILY | u32 | 1 | Shared route family for admitted workloads. |
| FITZ_WORKLOAD_AWS_ACCOUNT_ID | AWS account ID | Unset | Required for flat AWS workload trust. |
| FITZ_WORKLOAD_AWS_ISSUER | Exact HTTPS issuer URL | Unset | Required for flat AWS workload trust. |
| FITZ_WORKLOAD_AZURE_TENANT_ID | Azure tenant ID | Unset | Required for flat Azure workload trust. |
| FITZ_WORKLOAD_AZURE_CLIENT_ID | Azure client ID | Unset | Optional client ID constraint for an exact Azure workload binding. |
| FITZ_WORKLOAD_AZURE_TOKEN_VERSION | 1.0 or 2.0 | 2.0 | Azure access token version for flat Azure workload trust. |
| FITZ_AWS_IAM_TRUST_FILE | JSON file path | Unset | Enables AWS STS role tokens for broker CONNECT. See [AWS IAM authentication](aws-iam.md). |
| FITZ_JWT_JWKS_MAP | Comma-separated issuer=jwks_url pairs | Unset | Preferred runtime token verification mode when `FITZ_AUTH_REQUIRED=true`. JWKS URLs must be absolute URLs without credentials or fragments. By default, only `https` is accepted. A malformed value fails startup, including when workload identity is configured. |
| FITZ_JWT_HMAC_SECRET | Secret string | Unset | Local-development fallback. Enables HS256 tokens when JWKS is not configured. Externally reachable authenticated deployments should use issuer-scoped JWKS verification. |
| FITZ_JWT_AUDIENCES | Comma-separated audience strings | fitz,fitz-broker | Audience allowlist used by runtime JWKS verification. |
| FITZ_JWT_AUDIENCE | Single audience string | Alias fallback | Legacy/single-value fallback if FITZ_JWT_AUDIENCES is unset. |
| FITZ_JWT_ALLOW_INSECURE_HTTP | true or false | false | Allows `http://` JWKS URLs for local mock environments when set to `true`. Never enable this outside local development. |

## Claim Normalization

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_AUTH_CUSTOM_CLAIM | Namespaced JWT object claim key | Unset | Highest-priority permission source. Claim must contain a permissions array object payload. |
| FITZ_AUTH_PERMISSIONS_CLAIM | JWT array claim key (example: fitz://permissions) | Unset | Optional permission source checked after top-level permissions and before role/scp/scope sources. |
| FITZ_AUTH_ROLE_CLAIM | JWT array claim key | roles | Role claim source used for already-normalized Fitz permissions or recognized coarse scopes. |
| FITZ_AUTH_ORG_CLAIM | JWT string claim key (example: fitz://org_id) | Unset | Optional identity override checked before FITZ_ROUTE_FAMILY_CLAIM for route-family resolution. |

Permission source precedence is fixed:
1. FITZ_AUTH_CUSTOM_CLAIM
2. Top-level permissions
3. FITZ_AUTH_PERMISSIONS_CLAIM
4. FITZ_AUTH_ROLE_CLAIM
5. scp
6. scope

Identity claim lookup precedence is fixed:
1. FITZ_AUTH_ORG_CLAIM (if configured and present)
2. FITZ_ROUTE_FAMILY_CLAIM

## Admin API Authentication

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_ADMIN_AUTH_MODE | protected or open | protected | Admin auth mode. Open mode bypasses session login. |
| Root login username | `root` | `root` | Fixed administrative identity; it is not configurable. |
| FITZ_ROOT_PASSWORD | Non-empty secret | Unset | Required for protected root password login. Fitz hashes it in memory at startup; supply it from a deployment secret. |
| FITZ_ADMIN_SESSION_TTL_SECS | Positive integer seconds | 28800 | Root session cookie lifetime and an upper bound for the OIDC browser session, which is capped at eight hours. |
| FITZ_ADMIN_COOKIE_SECURE | true or false | true | Sets Secure cookie attribute for admin session cookie. Set false only for loopback/local non-TLS development. |
| FITZ_ADMIN_PUBLIC_ORIGIN | Exact URL origin, e.g. https://admin.example.com | Request host on local binds | Expected same-origin value for protected unsafe admin requests. Required for protected admin on non-loopback binds. Must not include a path, query, fragment, or trailing slash. |
| FITZ_ADMIN_ROUTE_FAMILIES | `*` or comma-separated route-family identifiers | `*` | Route families granted to the root password session. Empty and `*` both select wildcard access. |
| FITZ_ADMIN_JWT_SECRET | Secret string | Generated per process | Signs root password session cookies. Set a stable secret only when sessions must survive process restarts. |
| FITZ_ADMIN_OIDC_ISSUER | Exact HTTPS issuer URL | Unset | Enables provider discovery with the other required OIDC settings. |
| FITZ_ADMIN_OIDC_CLIENT_ID | Non-empty string | Unset | Confidential web application client ID. |
| FITZ_ADMIN_OIDC_CLIENT_SECRET | Non-empty secret | Unset | Secret for the server-side code exchange. |
| FITZ_ADMIN_OIDC_API_AUDIENCE | Non-empty identifier | Unset | Dedicated JWT audience for Fitz Admin. |
| FITZ_ADMIN_OIDC_PERMISSIONS_CLAIM | Claim name | permissions | Verified admin access-token claim containing permissions. |
| FITZ_ADMIN_OIDC_AUDIENCE_PARAMETER | audience, resource, or none | audience | Provider parameter used to request the admin API. Fitz always checks the access-token audience. |
| FITZ_ADMIN_OIDC_CLIENT_AUTH_METHOD | client_secret_post or client_secret_basic | Provider discovery | Token-endpoint client authentication method. |
| FITZ_ADMIN_OIDC_SCOPES | Space-separated scope strings | Unset | Provider scopes in addition to openid. |

Admin OIDC requires a configured HTTPS `FITZ_ADMIN_PUBLIC_ORIGIN`, secure
cookies, and protected mode. See the
[Auth0 setup walkthrough](admin-oidc.md#configure-auth0).

`FITZ_ADMIN_JWT_SECRET` is optional. When it is unset, Fitz generates a
process-ephemeral signing key and protected-admin sessions do not survive a
broker restart.

## Local Development Baseline

The repo compose files are local-development examples only:

- `compose.yml`, the provider-specific `compose.s3.yml`, `compose.azure.yml`, and `compose.gcs.yml` profiles, `compose.cloud.yml`, and `compose.sqrzl.yml` publish only to loopback and use local-development settings.
- `compose.yml`, the provider-specific profiles, and `compose.cloud.yml` keep `fitz-auth` on `FITZ_JWT_HMAC_SECRET` by default so local Compose startup stays short.
- Those same compose files keep `FITZ_ADMIN_AUTH_MODE=open` because the admin surface is loopback-only and meant for local inspection.
- Those same compose files set `FITZ_ASSUME_LOCAL_LOOPBACK_EDGE=true` because Fitz binds inside its container while Docker publishes the listeners only on host loopback. This does not assert TLS or enable HSTS.
- The built-in loopback defaults for `FITZ_WS_ALLOWED_ORIGINS` are only for local development.

To exercise issuer/JWKS plumbing locally instead of the default HMAC flow:

- Start `docker compose -f compose.yml -f compose.jwks.yml up --build`, or layer the same overlay onto a provider-specific profile or `compose.cloud.yml`.
- `compose.jwks.yml` starts a local `fitz-jwks` service and sets:
  - `FITZ_JWT_ALLOW_INSECURE_HTTP=true`
  - `FITZ_JWT_JWKS_MAP="https://fitz.mock/=http://fitz-jwks:8080/.well-known/jwks.json"`
- Tokens in that mode must use `iss=https://fitz.mock/` and the mock JWKS key material documented in [quick-start.md](quick-start.md).

## Externally Reachable Deployment Baseline

For authenticated browser or API deployments outside local development:

- Set `FITZ_AUTH_REQUIRED=true`.
- Configure runtime JWT verification with `FITZ_JWT_JWKS_MAP`; the shared HMAC secret is a local-development fallback.
- Set `FITZ_ASSUME_EXTERNAL_TLS=true` when TLS terminates outside Fitz.
- Do not set `FITZ_ASSUME_LOCAL_LOOPBACK_EDGE`; it is only for host-loopback local container publishing.
- Set `FITZ_WS_ALLOWED_ORIGINS` to the exact public SPA origins allowed to open browser WebSockets.
- Set `FITZ_ADMIN_AUTH_MODE=protected`, configure [admin OIDC](admin-oidc.md) or provide `FITZ_ROOT_PASSWORD` from a secret, set `FITZ_ADMIN_PUBLIC_ORIGIN=https://admin.example.com`, and keep `FITZ_ADMIN_COOKIE_SECURE=true`.
- Expect protected-admin session cookies to expire on broker restart because the signing key is generated in memory per process.
- Keep Fitz reachable only from your TLS terminator or other trusted network boundary.

For the auth and browser-perimeter checklist, see
[../operations/auth-browser-deployment.md](../operations/auth-browser-deployment.md).

## Storage and Durability

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_STORAGE_MODE | memory, local, or cloud | local | Selects storage backend mode. |
| FITZ_STORAGE_PATH | Filesystem path | ./.fitz | Local storage path when FITZ_STORAGE_MODE=local. |
| FITZ_STORAGE_PROVIDER | Provider identifier | Unset | Required in cloud mode. Selects the configured blob/object storage backend. |
| FITZ_STORAGE_PREFIX | Prefix string | Unset | Optional object key namespace prefix in cloud mode. |
| FITZ_STORAGE_CACHE_PATH | Filesystem path | ./.fitz-cloud-cache | Local cache path for cloud-backed storage mode. |
| FITZ_STORAGE_CLOUD_DURABILITY | background or strict | background | Cloud policy for broker-selected Schedule writes. KV and Stream require a client choice on COMMIT: Buffered always uses CloudAsync and Sync always uses CloudStrict. `background` completes at Midge's local cloud commit barrier and uploads asynchronously; `strict` waits for provider acknowledgement. |
| FITZ_STORAGE_LEASE_TTL_SECS | Integer seconds, at least 30 | 30 | TTL for the embedded Midge primary storage-writer lease. Midge renews at one third of this interval. Increasing it reduces provider lease traffic but extends takeover after an ungraceful failure; graceful shutdown explicitly releases the lease. |
| FITZ_STORAGE_WRITER_GENERATION | Positive unsigned integer | Unset | Enables Midge generation-ordered writer handoff for shared local or cloud storage. The operator must supply a strictly higher value for each replacement deployment and image rollback; Fitz never generates this value. Rejected in memory mode. |
| FITZ_STORAGE_WRITER_DRAIN_GRACE_MS | Unsigned integer milliseconds | 250 ms (Midge default) | Optional transaction drain grace for a configured writer handoff. Unset preserves Midge's default; setting this without `FITZ_STORAGE_WRITER_GENERATION` fails startup. |
| FITZ_STORAGE_MEMTABLE_MIB | Positive integer MiB | Auto | Optional explicit memtable size override for embedded engine. |
| FITZ_STORAGE_MEMORY_BUDGET_MIB | Positive integer MiB | Midge `Auto` | Optional explicit Midge engine memory ceiling. In cloud mode, use at least 256 MiB. At smaller budgets, storage can stop accepting writes until a restart, and the broker logs a warning at startup. See [Memory for cloud storage](../operations/performance-tuning.md#memory-for-cloud-storage). |
| FITZ_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_MIB | Positive integer MiB | Derived from engine memory budget | Optional startup WAL recovery allowance for cloud storage. |
| FITZ_STORAGE_CPU_MILLICORES | Unsigned integer millicore count | Midge process-affinity/CPU-quota allocation | Optional explicit Midge CPU allowance. Values are in millicores: `1000` is one CPU core. |
| FITZ_STREAM_STORAGE_LAYOUT | promotion-frontier or frontier | promotion-frontier | Stream layout selector. `promotion-frontier` is the only supported layout; any other value warns and falls back to it. |

For the first migration from a legacy Midge writer, stop that writer cleanly
before starting Fitz with `FITZ_STORAGE_WRITER_GENERATION`. For each later
replacement using the same shared storage, increase the generation, including
when rolling back to an earlier Fitz image. A handoff makes `/healthz` and
`/readyz` unavailable while the incumbent drains; Fitz restores readiness if
Midge resumes `Serving`, and shuts down promptly after Midge reports
`Retired`. This uses Midge's transaction drain grace, not the longer
`FITZ_DRAIN_GRACE_SECS` session drain. `/targetz` exposes the configured
generation and current writer-handoff state to a separate deployment
controller, but Fitz does not choose or persist generations automatically.

Schedule persistence follows the selected storage mode. `memory` mode uses
best-effort writes and does not promise restart recovery. Persistent local mode
waits for local sync, background-cloud mode completes at Midge's local cloud
commit barrier while provider upload continues asynchronously, and strict-cloud
mode waits for provider acknowledgement. Definitions and unresolved fire claims have no
age-based expiry; cancellation or deletion is the explicit resolution path.

### Provider-Specific FITZ Keys

| Key | Used By | Notes |
| --- | --- | --- |
| FITZ_STORAGE_BUCKET | Bucket-shaped providers | Required when the selected provider uses bucket-style naming. |
| FITZ_STORAGE_CONTAINER | Container-shaped providers | Required when the selected provider uses container-style naming. |
| FITZ_STORAGE_ENDPOINT | Emulator/custom endpoint | Required when the selected provider needs an explicit endpoint. |
| FITZ_STORAGE_REGION | Region string | Required when the selected provider needs an explicit region. |
| FITZ_STORAGE_NAMESPACE | Namespace string | Required when the selected provider needs an explicit namespace. |
| FITZ_STORAGE_FORCE_PATH_STYLE | true or false | Path-style addressing toggle for compatible object providers. |

### Valid Storage Providers

| `FITZ_STORAGE_PROVIDER` | Required Fitz settings | Credential source and notes |
| --- | --- | --- |
| `aws-s3` | `FITZ_STORAGE_BUCKET`; `FITZ_STORAGE_REGION` or `AWS_REGION` | AWS SDK credential chain. |
| `s3-compatible` | `FITZ_STORAGE_BUCKET`, `FITZ_STORAGE_ENDPOINT` | `FITZ_STORAGE_REGION` defaults to `us-east-1`; path style defaults to true; credentials come from the S3 environment credential source. |
| `minio` | `FITZ_STORAGE_BUCKET`, `FITZ_STORAGE_ENDPOINT` | S3-compatible environment credentials. |
| `wasabi` | `FITZ_STORAGE_BUCKET`, `FITZ_STORAGE_REGION` | Endpoint defaults to `https://s3.<region>.wasabisys.com`; environment credentials. |
| `oci-s3` | `FITZ_STORAGE_BUCKET`, `FITZ_STORAGE_NAMESPACE`, `FITZ_STORAGE_REGION` | OCI S3-compatible endpoint is derived unless overridden; environment credentials. |
| `azure-blob` | `FITZ_STORAGE_CONTAINER` | Uses `AZURE_STORAGE_CONNECTION_STRING`, or `AZURE_STORAGE_ACCOUNT_NAME` with an account key, SAS token, or the provider default credential chain. |
| `gcs` | `FITZ_STORAGE_BUCKET` | Uses a GCS HMAC pair, service-account file, or the provider default credential chain. |
| `sqrzl-s3` | None | Local emulator S3 front door; bucket and endpoint have Compose-oriented defaults. |
| `sqrzl-azure` | None | Local emulator Azure front door; container and endpoint have Compose-oriented defaults. |
| `sqrzl-gcs` | None | Local emulator GCS front door; bucket and endpoint have Compose-oriented defaults. |

Any other provider identifier is rejected at startup. The `sqrzl-*` providers
are local emulator settings, not external provider choices.

## Domain Timeouts and Retention

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_SCHEDULE_PRELOAD_TIMEOUT_SECS | Positive integer second count | 120 | Maximum aggregate wait for required Schedule actor preload during startup. Expiry fails startup with an explicit timeout rather than leaving the broker wedged indefinitely. |
| FITZ_QUEUE_WRITE_POLICY | legacy `fast` only | unset | Deprecated: Queue persistence is always best effort. `fast` is accepted for compatibility; `buffered`, `strict`, and other values fail startup. |
| FITZ_QUEUE_LOSS_WINDOW_MS | Positive integer millisecond count | 100 | Target background flush interval for best-effort Queue writes; not a durability deadline. Accepted enqueues and ACKs can be lost before persistence completes. |
| FITZ_QUEUE_MAX_ATTEMPTS | Integer, 1 to 4294967295 | Unset (unlimited) | Broker-wide reservation-count limit before a message enters best-effort dead-letter state. Applied to every queue at startup; zero, empty, malformed, and out-of-range values fail startup. See [Queue retry limits](../clients/spec/queue-rpc.md#retry-limit-and-dead-letters). |
| FITZ_QUEUE_MESSAGE_TTL_DAYS | Integer days, 1 to 4294967295 | Unset (no expiry) | Default lifetime from publish, including delayed and inflight time. A negotiated per-publish TTL in hours overrides it. Zero and invalid values fail startup. |
| FITZ_QUEUE_DLQ_TTL_DAYS | Integer days, 1 to 4294967295 | Unset (no DLQ cap) | Retention from DLQ entry, capped by the original message expiry. Both header and body use Midge TTL. Zero and invalid values fail startup. |
| FITZ_KV_IDLE_TRANSACTION_TTL_SECS | Positive integer second count | 20 | Idle limit for a read-only or read-write KV transaction. Time spent waiting inside the broker does not count. Each route family checks every 250 ms and rolls back up to 256 idle transactions per pass. A backlog can delay release of locks and snapshots. Later requests for an expired transaction answer `1050` and the client must repeat the transaction. Set the limit above the longest client pause within a transaction and below the workload handoff timeout. See [open KV transactions](../operations/resource-limits.md#open-kv-transactions). |
| FITZ_RPC_CANCELLATION_GRACE_MS | Integer milliseconds, 0 through 86400000 | 5000 | Grace an RPC worker gets to acknowledge cancellation cleanup after a request times out or is cancelled. Invalid values log a warning and keep the default. See [rpc-cancellation-lifecycle.md](../development/rpc-cancellation-lifecycle.md). |

## Stream Registration Limits

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_STREAM_MAX_SUBSCRIPTIONS_PER_SESSION | Positive integer | 10000 | Total retained Stream registrations per session across exact and wildcard selectors. |
| FITZ_STREAM_SUBSCRIPTION_BUDGET_MIB | Positive integer MiB | 128 | Retained Stream registration charges across one broker. Each registration costs 512 bytes plus the original selector and canonical selector path lengths in bytes. |
| FITZ_STREAM_MAX_READ_FILTERS_PER_SESSION | Positive integer | 256 | Maximum number of distinct live Stream READ filter handles per session. |
| FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB | Positive integer MiB | 16 | Retained Stream READ filter charges per session. Must be at most the broker-wide budget. |
| FITZ_STREAM_READ_FILTER_BUDGET_MIB | Positive integer MiB | 64 | Retained Stream READ filter charges across the broker. See [Stream READ filters](../operations/resource-limits.md#stream-read-filters) for the charge formula and the larger deployment preset. |

## Migrating renamed settings

Replace these keys in your deployment configuration before upgrading. Fitz
reads the new names and uses defaults when those names are absent.

| New key | Previous key | Previous unit |
| --- | --- | --- |
| `FITZ_DRAIN_GRACE_SECS` | `FITZ_DRAIN_GRACE_SECONDS` | Seconds |
| `FITZ_QUEUE_MESSAGE_TTL_DAYS` | `FITZ_QUEUE_MESSAGE_TTL` | Days |
| `FITZ_QUEUE_DLQ_TTL_DAYS` | `FITZ_QUEUE_DLQ_TTL` | Days |
| `FITZ_MAX_MESSAGE_KIB` | `FITZ_MAX_MESSAGE_BYTES` | Bytes |
| `FITZ_MIN_MEMORY_MIB` | `FITZ_MIN_MEMORY_BYTES` | Bytes |
| `FITZ_STORAGE_MEMTABLE_MIB` | `FITZ_STORAGE_MEMTABLE_BYTES` | Bytes |
| `FITZ_STORAGE_MEMORY_BUDGET_MIB` | `FITZ_STORAGE_MEMORY_BUDGET_BYTES` | Bytes |
| `FITZ_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_MIB` | `FITZ_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_BYTES` | Bytes |
| `FITZ_STREAM_SUBSCRIPTION_BUDGET_MIB` | `FITZ_STREAM_SUBSCRIPTION_BUDGET_BYTES` | Bytes |
| `FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB` | `FITZ_STREAM_READ_FILTER_BYTES_PER_SESSION` | Bytes |
| `FITZ_STREAM_READ_FILTER_BUDGET_MIB` | `FITZ_STREAM_READ_FILTER_BUDGET_BYTES` | Bytes |

For duration keys, copy the existing number to the new key.
For example, if you already set `FITZ_QUEUE_MESSAGE_TTL=7` and
`FITZ_QUEUE_DLQ_TTL=3`, the equivalent configuration is:

```dotenv
FITZ_QUEUE_MESSAGE_TTL_DAYS=7
FITZ_QUEUE_DLQ_TTL_DAYS=3
```

For size keys, divide the old byte count by 1,024 for `_KIB` or by 1,048,576
for `_MIB`. For example, `FITZ_STREAM_READ_FILTER_BUDGET_BYTES=805306368`
becomes `FITZ_STREAM_READ_FILTER_BUDGET_MIB=768`. If the result has a remainder,
choose a whole number within the supported range before upgrading.

## Observability and Telemetry

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_LOG_FORMAT | text or json | text | Log formatter style. |
| FITZ_LOG_LEVEL | trace, debug, info, warn, etc | info | Base log level for Fitz logger. |
| FITZ_METRICS_BIND_ADDR | IP or hostname | 127.0.0.1 | Bind address for the dedicated unauthenticated Prometheus listener. |
| FITZ_METRICS_PORT | u16 port | 9090 | Prometheus metrics endpoint port on the dedicated listener. |
| FITZ_HOT_PATH_METRICS | 1/true/yes/on to enable | false | Enables expensive hot-path attribution metrics. |
| FITZ_SERVICE_INSTANCE_ID | String | Generated UUID | Service instance metadata for tracing resources. |
| FITZ_DEPLOYMENT_ENVIRONMENT | String | unknown | Deployment environment metadata for tracing resources. |
| FITZ_OTEL_SAMPLE_RATIO | Float between 0.0 and 1.0 | 1.0 | Sampling ratio for new traces. A caller's sampling decision is kept. |
| FITZ_OTEL_RECORD_ROUTES | `true` or unset | unset | Record the concrete route of each request on its span. |

### Non-FITZ Telemetry Keys Read by Runtime

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| RUST_LOG | tracing env filter syntax | Unset | If set, takes precedence over FITZ_LOG_LEVEL filter construction. |
| OTEL_ENABLED | true or false | true | Enables OTLP tracing and any configured OTLP metrics. See [OpenTelemetry](../operations/observability.md#opentelemetry). |
| OTEL_EXPORTER_OTLP_ENDPOINT | URL | http://localhost:4317 | OTLP gRPC collector endpoint. |
| OTEL_METRICS_EXPORTER | `otlp` or `none` | none | Set to `otlp` to export broker and Midge storage metrics. |
| OTEL_METRIC_EXPORT_INTERVAL | Milliseconds | 60000 | Interval between Midge metric exports when enabled. |

## Cloud Provider Credential and Platform Keys

These keys are read in cloud provider builders when FITZ_STORAGE_MODE=cloud.

| Key | Description |
| --- | --- |
| Provider-native region variables | Region fallback when `FITZ_STORAGE_REGION` is not set and the provider supports native region discovery. |
| Provider-native credential variables | Credential fallback when credentials are supplied through the process environment. |
| Provider-native project or account variables | Optional provider metadata when the selected backend requires it. |

## MCP Control Plane

These keys configure the optional MCP admin endpoint under `crates/fitz-server/src/api/mcp`. Their
semantics, defaults, and security requirements are documented in
[mcp-control-plane.md](../admin/mcp-control-plane.md) and the pages under
`docs/admin/mcp/`; this table only makes the names discoverable.

| Key | Documented in |
| --- | --- |
| FITZ_MCP_HTTP_ENABLED, FITZ_MCP_HTTP_URL, FITZ_MCP_PUBLIC_URL, FITZ_MCP_ALLOWED_ORIGINS, FITZ_MCP_DOCUMENTATION_URL | [mcp-control-plane.md](../admin/mcp-control-plane.md) |
| FITZ_MCP_OAUTH_ISSUER, FITZ_MCP_OAUTH_AUDIENCE, FITZ_MCP_OAUTH_PUBLIC_KEY_FILE, FITZ_MCP_BEARER_TOKEN_FILE | [mcp-control-plane.md](../admin/mcp-control-plane.md), [oauth-provider.md](../admin/mcp/oauth-provider.md) |
| FITZ_MCP_MUTATIONS_ENABLED, FITZ_MCP_ACTION_TARGET, FITZ_MCP_ACTION_AUDIT_FILE | [mcp-control-plane.md](../admin/mcp-control-plane.md) |

## Fault Injection

| Key | Allowed Values / Format | Default | Description |
| --- | --- | --- | --- |
| FITZ_DESTROYER_FAILPOINTS | `enabled` or unset | Unset | Enables the `POST /destroyer/failpoints/...` routes that panic a live domain actor to rehearse fail-closed behavior. They require a wildcard admin session and a same-origin request. Test-only; never set it on a broker that serves traffic. See [sessions-status-safety.md](../admin/api/sessions-status-safety.md#fault-injection-routes). |

## Compose-Only Convenience Key

| Key | Scope | Description |
| --- | --- | --- |
| FITZ_SQRZL_PROVIDER | compose.cloud.yml only | Chooses the local emulator front door in the compose flow. Not read directly by runtime code. |

## Removed or Unsupported Keys

| Key | Status | Replacement |
| --- | --- | --- |
| FITZ_ADMIN_USERNAME | Removed; the root identity is fixed | Use username `root`. |
| FITZ_ADMIN_PASSWORD_HASH | Removed | Use `FITZ_ROOT_PASSWORD`; Fitz hashes the secret in memory at startup. |
| FITZ_ADMIN_OPEN_USERNAME | Removed | Open mode also uses the fixed `root` principal. |
| FITZ_AUTH_ALLOW_JWT_ROUTE_FAMILY | Removed and rejected at startup | Use FITZ_ROUTE_FAMILY_MAP and claim-based identity mapping instead. |
| FITZ_STORAGE_ACCOUNT | Not consumed by Fitz | Use provider-native Azure settings documented above. |
