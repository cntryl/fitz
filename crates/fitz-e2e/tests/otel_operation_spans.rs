//! Broker operation spans, seen through an in-memory OpenTelemetry exporter.

mod fixtures;

mod otel_operation_spans {
    mod cloud_uploads;
    mod harness;
    mod privacy;
    mod spans;
    mod stored_trace_context;
    mod trace_context;
}
