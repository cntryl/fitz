//! Broker operation spans, seen through an in-memory OpenTelemetry exporter.

mod fixtures;

mod otel_operation_spans {
    mod harness;
    mod privacy;
    mod spans;
    mod trace_context;
}
