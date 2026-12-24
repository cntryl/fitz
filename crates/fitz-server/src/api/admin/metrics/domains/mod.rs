mod kv;
mod lease;
mod notice;
mod queue;
mod rpc;
mod schedule;
mod stream;

use crate::boot::Runtime;

pub(super) fn append_domain_metrics(
    output: &mut String,
    runtime: &Runtime,
    family: Option<u64>,
    watermarks: Option<&crate::domains::stream::metrics::StreamDurableMetricsSnapshot>,
) {
    kv::append_metrics(output, runtime);
    notice::append_metrics(output, runtime);
    queue::append_metrics(output, runtime);
    rpc::append_metrics(output, runtime, family);
    lease::append_metrics(output, runtime);
    stream::append_metrics(output, runtime, watermarks);
    schedule::append_metrics(output, runtime);
}

#[cfg(test)]
pub(in crate::api::admin::metrics) fn append_stream_metrics_with_collector(
    output: &mut String,
    runtime: &Runtime,
    metrics: &crate::observability::metrics::MetricsCollector,
) {
    stream::append_metrics_with_collector(output, runtime, metrics, None);
}
