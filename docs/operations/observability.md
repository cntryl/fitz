# Observability

Fitz exposes process metrics, authenticated admin metrics, and health probes.
Metric names containing `tlv` are retained for compatibility; they describe
Wire2 message codec activity.

## OpenTelemetry

Fitz exports **traces** to an OTLP gRPC receiver. Metrics are scraped from
the Prometheus endpoint, and logs go to stderr. Collect those signals
separately. The broker does not publish metrics or logs over OTLP.

For a Collector sidecar in the same task, app or Pod, use:

```dotenv
OTEL_ENABLED=true
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317
FITZ_OTEL_SAMPLE_RATIO=0.1
FITZ_DEPLOYMENT_ENVIRONMENT=production
FITZ_LOG_FORMAT=json
```

Export is enabled by default and defaults to `http://localhost:4317`. Set
`OTEL_ENABLED=false` for a deployment with no trace receiver. The sampling
ratio defaults to `1.0`. Trace resources use `service.name=fitz` and include
the build version, instance ID and deployment environment. Set
`FITZ_SERVICE_INSTANCE_ID` if the orchestrator supplies a unique instance
identifier. Otherwise Fitz generates one.

This minimal Collector config verifies trace receipt on the sidecar. The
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
```

For a separate in-network Collector, point the endpoint at its OTLP gRPC
address and restrict receiver access to the broker. Keep ports `4317` and
`9090` off the public UI/API ingress. Use the Collector's authenticated TLS
export path for remote backends. Generate a broker request and look for
`service.name=fitz` in the trace receiver. During that check, set sampling to
`1.0` so a single request is observable.

For metrics, use a Prometheus receiver or the platform's existing scraper.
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
- `fitz_admin_observation_overload_rejections_total` counts REST, MCP, and
  Prometheus observations rejected because shared admin worker capacity was
  full. MCP also exports its own admission counters. This signal describes
  admin observation load and does not by itself mean data-plane work was
  rejected.

## Health probes

- `/livez` reports process liveness and is intended for restart decisions.
- `/startupz` reports whether startup has completed.
- `/readyz` and `/healthz` report readiness to serve customer traffic.
- `/targetz` reports orchestration status for a standby and must not be used
  for customer traffic admission.

See the [probe and metrics reference](../admin/api/overview-probes-metrics.md)
for response contracts, shutdown behavior, and single-writer handoff details.
