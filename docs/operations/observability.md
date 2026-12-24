# Observability

Fitz exposes process metrics, authenticated admin metrics, and health probes.
Metric names containing `tlv` are retained for compatibility; they describe
Wire2 message codec activity.

## OpenTelemetry

Fitz exports broker and Midge storage **traces** to an OTLP gRPC receiver.
Set `OTEL_METRICS_EXPORTER=otlp` to also export broker and Midge storage
**metrics**. Prometheus scraping of `/metrics` works with or without it.
Collect logs from stderr.

For a Collector sidecar in the same task, app or Pod, use:

```dotenv
OTEL_ENABLED=true
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317
OTEL_METRICS_EXPORTER=otlp
FITZ_OTEL_SAMPLE_RATIO=0.1
FITZ_DEPLOYMENT_ENVIRONMENT=production
FITZ_LOG_FORMAT=json
```

Traces are enabled by default and the endpoint defaults to `http://localhost:4317`.
Set `OTEL_ENABLED=false` for a deployment with no OTLP receiver. The trace sampling
ratio defaults to `1.0` and applies to traces the broker starts. A request
that carries a caller's trace context keeps the caller's sampling decision.
Both signals use `service.name=fitz` and include
the build version, instance ID and deployment environment. Set
`FITZ_SERVICE_INSTANCE_ID` if the orchestrator supplies a unique instance
identifier. Otherwise Fitz generates one.

### Operation spans

Each client request has one `info` server span, named
`fitz.<domain>.<operation>` (for example `fitz.kv.commit`), for KV, Stream,
Queue, Notice, RPC, Lease, and Schedule. It ends when the response is queued for
the client. An RPC request span lasts until the terminal response to the caller.
The default log filter exports these spans. They are not written to the log.

| Attribute | Meaning |
|---|---|
| `fitz.domain`, `fitz.operation` | Domain and operation name. |
| `fitz.outcome` | `ok`, `error`, `cancelled`, `accepted` (no reply was due), or `abandoned` (the session ended first). |
| `fitz.error.code`, `error.type` | Fitz error code of a failed request. The span status is also set to error. |
| `fitz.request.bytes`, `fitz.response.bytes` | Payload sizes. |
| `fitz.route.scheme` | Route scheme, such as `kv`. |
| `fitz.route` | Concrete route. Recorded only with `FITZ_OTEL_RECORD_ROUTES=true`. |
| `fitz.mailbox.wait_us` | Microseconds from handoff to the domain until its thread started the request. |
| `fitz.commit_queue.wait_us` | Microseconds a Stream COMMIT was held for a shared commit. |

`midge.commit` is a child of the operation that performed it. KV writes commit at
KV COMMIT. Stream APPEND only stages events; the storage commit is under Stream
COMMIT. When several Stream COMMIT requests share one storage commit, it sits
under a `fitz.commit_group` span that is a child of the first request's span and
is linked to and from the others. Time queued inside Midge is part of
`midge.commit`. With cloud storage, the upload that carries a commit to the
provider [links to it](#cloud-uploads).

A client that negotiates the
[`trace_context`](../clients/spec/extension-registry.md#trace_context)
capability has its operation spans joined to its own trace.

Queue messages and Stream events keep the trace context they were sent with.
RESERVE, READ and Stream NOTIFY return it to clients that negotiated the
capability, also when the broker exports no traces itself. A consumer should
link its span to that context and not continue the trace, because a message or
event can be handled much later and more than once. The broker's own RESERVE and
READ spans have no link to it. The value is never logged and never shown in the
admin API. Each stored one takes up to 1,024 bytes and a small row of its own;
messages and events without one take no additional space. The reported size of a
stream does not include it.

At the default log filter, spans and metrics carry no keys, values, message
bodies, credentials, or (unless opted in) concrete routes. Broker log events are
not exported as span events; Midge's are. Spans carry `thread.id` and
`thread.name`, and no `code.*` or `target` attributes. A more verbose `RUST_LOG`
filter exports additional diagnostic spans that do not make this promise.

### Cloud uploads

With cloud storage, each upload of a part of the write-ahead log is a
`midge.cloud.upload` span. It is a trace of its own, because one upload can carry
the commits of many requests, and it links to the `midge.commit` span of each. To
follow a request to the provider, take the `midge.commit` beneath its operation
span and look for the upload that links to it. The link is only on the upload.
`midge.cloud.commits` is the number of commits it carries.

A `Sync` COMMIT waits for its upload. A `Buffered` COMMIT is answered first, and
its upload normally starts within about half a second. A failed upload has an error
status, and its retry is a new span with the same links.

These have no link:

- Queue writes. They skip the write-ahead log and reach the provider when storage
  flushes its memory. No `midge.cloud.upload` span covers them.
- Uploads of data files and storage metadata. They have no span of this kind.
- Commits beyond 128 in one upload, or beyond 1,024 in all uploads that are not
  complete, as in a provider outage. `midge.cloud.commits` still counts them.
- Uploads that finish the log of an earlier broker process after a restart.

With `FITZ_OTEL_SAMPLE_RATIO` below `1.0`, uploads are sampled on their own. The
upload of a sampled commit can be missing, and a link can point to a commit that
was not exported.

### Broker metrics

With `OTEL_METRICS_EXPORTER=otlp`, every broker metric is also sent over OTLP
under its Prometheus name. Histograms are sent as cumulative
`<name>_bucket` series with an `le` attribute, `<name>_sum` and `<name>_count`.

### Storage spans

Storage spans include `midge.commit`, `midge.recovery`, and `midge.compaction`.
If you supply a custom `RUST_LOG` filter, include `cntryl_midge=info` to see
Midge spans. Storage metrics use the `cntryl-midge` instrumentation scope.
Use `midge.commit.duration` grouped by `midge.durability` to compare commit
policies, and `midge.wal.fsync.duration` and `midge.write.stalls` to investigate
slow commits. The default metric export interval is 60 seconds.

This minimal Collector config verifies trace and metric receipt on the sidecar. The
debug exporter is for a smoke test. Replace it with an authorized backend
exporter for normal operation.

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 127.0.0.1:4317
processors:
  batch: {}
exporters:
  debug: {}
service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [debug]
    metrics:
      receivers: [otlp]
      processors: [batch]
      exporters: [debug]
```

For a separate in-network Collector, point the endpoint at its OTLP gRPC
address and restrict receiver access to the broker. Keep ports `4317` and
`9090` off the public UI/API ingress. Use the Collector's authenticated TLS
export path for remote backends. Generate a broker request and look for
`service.name=fitz` in the trace receiver. During that check, set sampling to
`1.0` so a single request is observable.

For broker metrics without OTLP, use a Prometheus receiver or the platform's existing scraper.
A colocated Collector can use `127.0.0.1:9090/metrics`. For a separate scraper,
configure the metrics bind address and restrict network access to that
scraper. Collect stderr through the platform log pipeline or a Collector
distribution with a container log receiver.
[OpenTelemetry Collector configuration](https://opentelemetry.io/docs/collector/configuration/)

## Metrics

- `/metrics` is served by the dedicated listener configured with
  `FITZ_METRICS_BIND_ADDR` and `FITZ_METRICS_PORT`. It is unauthenticated and
  should be kept on a trusted network.
- `/api/v1/{family}/metrics` returns authenticated, family-scoped structured
  metrics. `/api/v1/all/metrics` requires wildcard authority.
- Metrics include counters, gauges, and histograms for broker, domain,
  transport, and storage activity. Metric names and labels are part of the
  admin API contract; see [admin API overview](../admin/api/overview-probes-metrics.md)
  and [admin API reference](../admin/admin-api.md).
- Histograms have the Prometheus series `<name>_bucket`, `<name>_sum` and
  `<name>_count`. `le` and the sum are in the unit that the name ends with,
  milliseconds (`_ms`) or microseconds (`_us`).
- Domain gauges add up all route families. A family that failed closed no
  longer counts, and periodic maintenance skips it: the broker logs the failure
  once and counts it in the domain's `family_failed_closed` counter.
- `fitz_notice_publishes_total` counts each accepted publish once, with or
  without subscribers, since the broker started. It is on `/metrics`, in
  `/api/v1/{family}/metrics` and in MCP. The publish counts and rates of a route
  also leave out refused publishes. Notice `publishes_per_second` covers the
  last minute.
- `fitz_admin_observation_overload_rejections_total` counts REST, MCP, and
  Prometheus observations rejected because shared admin worker capacity was
  full. MCP also exports its own admission counters. This signal describes
  admin observation load and does not by itself mean data-plane work was
  rejected.
- `fitz_transport_dropped_messages_total{domain="notice"}` counts Notice publishes
  that were dropped because the frames waiting in the broker left no room for
  them. Only publishes that did not ask for an acknowledgement are dropped; all
  other requests get an answer. If it rises, a domain is slow or clients send
  faster than the broker works. See
  [transport byte admission](resource-limits.md#transport-byte-admission).
- `fitz_pending_handshakes` reports handshakes in progress. The
  `fitz_admission_rejections_tcp_pending_total` and
  `fitz_admission_rejections_websocket_pending_total` counters report pending
  capacity rejections. `fitz_admission_rejections_http_pending_total` counts
  sockets rejected before HTTP headers identify whether they are upgrades.
  `fitz_handshake_timeouts_tcp_total` and
  `fitz_handshake_timeouts_websocket_total` count deadline expirations.
- `fitz_write_timeouts_tcp_total` and `fitz_write_timeouts_websocket_total` count
  connections that the broker closed because the client took nothing of what waited
  for it for 60 seconds. If they rise, look for clients that hang or do not read
  their connection. See
  [clients that take nothing](resource-limits.md#clients-that-take-nothing).
- `fitz_session_cleanup_pending` and `fitz_session_cleanup_oldest_age_ms`
  report cleanup retry backlog and age. A confirmed permanent cleanup delivery
  failure increments `fitz_session_cleanup_permanent_failures_total` and
  withdraws readiness; investigate the failed domain before replacing the broker.
  `fitz_session_cleanup_inflight` counts closes currently waiting for or
  performing their initial cleanup handoff, and
  `fitz_session_cleanup_inflight_oldest_age_ms` reports their oldest age at
  scrape time.

Tune `FITZ_MAX_PENDING_CONNECTS` against handshake latency and resource use
under representative connection bursts, keeping `FITZ_MAX_CONNECTIONS`
within the broker's file descriptor and memory budget. Sessions are ephemeral;
reconnecting clients rebuild their session-owned state.

### RPC call outcomes

`fitz_rpc_requests_total` counts each call once, when the broker takes or
refuses it. When the call ends for its caller, exactly one of these counts it:

| Counter | Counts a call when |
| --- | --- |
| `fitz_rpc_success_total` | The worker's final response was handed to the caller's connection. The broker does not read response bodies, so an answer in which the worker reports an error of its own is a success. |
| `fitz_rpc_failure_total` | The broker ended or refused the call with an error: a timeout, a lost worker, a broken stream, a failed route family, no worker, no permission, no capacity, no room for the request in the [transport buffers](resource-limits.md#transport-byte-admission), too many open requests on the connection, or a request it cannot read or deliver. |
| `fitz_rpc_cancelled_total` | The caller cancelled the call, or disconnected before the final answer. |

The difference between `fitz_rpc_requests_total` and the sum of the three is the
number of calls that still wait for an answer. `fitz_rpc_requests_pending` can be
higher, because a worker keeps the slot of a cancelled or timed-out call until it
confirms its cleanup.

`fitz_rpc_backpressure_rejects_total` also counts a refused call if its route
family or the broker is full. It does not if the call was refused for a limit of
its own connection, even if the family is full as well: too many open requests, or
too many bytes or messages that wait.

`fitz_rpc_worker_queue_full_total` counts how often a worker had free credit but no
room for a call in its outbound queue. The call can go to another worker, wait
or get 6005 if the family has no room. One call can count several times.
It also counts when the
[transport buffers](resource-limits.md#transport-byte-admission) of the route family
or the broker are full because of other clients. If it grows steadily and they are
not, workers read too slowly for their `max_concurrent`.

The first final answer decides. A caller that waits for a second without its
route family getting to the call is told that the call timed out, and the call is
a failure from then on, even if the family still runs it later and the worker
answers. A call whose caller disconnects just before the answer arrives can count
as a success or as a failure instead of as cancelled, because the broker cleans up
the caller's session a moment later.

A cancelled call says nothing about the health of the broker or its workers, so
it is left out of both other counters. For an error rate, divide failures by the
sum of successes and failures. A cancellation that the worker does not support
ends nothing: the call goes on and counts by how it ends.

When the broker shuts down it first closes all connections, so the calls that
are open then count as cancelled or as failed, depending on whether the caller's
or the worker's connection is cleaned up first.

`fitz_rpc_latency_ms` covers successes and failures. It runs from the moment the
broker received the request to its final answer, and so includes the time that
the call waited for a worker.

## Health probes

- `/livez` reports process liveness and is intended for restart decisions.
- `/startupz` reports whether startup has completed.
- `/readyz` and `/healthz` report readiness to serve customer traffic.
- `/targetz` reports orchestration status for a standby and must not be used
  for customer traffic admission.

These probes are available on both the main HTTP listener and the dedicated
metrics listener. For a probe path isolated from main-listener connection
load, configure the orchestrator to use `FITZ_METRICS_BIND_ADDR` and
`FITZ_METRICS_PORT`, for example `http://127.0.0.1:9090/readyz`. The dedicated
listener is unauthenticated; restrict its network access. Its connection count,
header read time, and connection lifetime are bounded.

See the [probe and metrics reference](../admin/api/overview-probes-metrics.md)
for response contracts, shutdown behavior, and single-writer handoff details.
