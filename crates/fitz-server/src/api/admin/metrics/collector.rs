use crate::boot::{observability, Runtime};
use crate::observability::metrics::append_histogram_samples;
use std::collections::BTreeSet;
use std::fmt::Write as _;

fn existing_metric_types(output: &str) -> BTreeSet<String> {
    output
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE "))
        .filter_map(|line| line.split_whitespace().next())
        .map(str::to_string)
        .collect()
}

/// Claim `name` for one metric. Returns `false` when the page has it already.
fn append_metric_metadata(
    output: &mut String,
    emitted_types: &mut BTreeSet<String>,
    name: &str,
    metric_type: &str,
    help: &str,
) -> bool {
    if !emitted_types.insert(name.to_string()) {
        return false;
    }

    let _ = writeln!(output, "# HELP {name} {help}");
    let _ = writeln!(output, "# TYPE {name} {metric_type}");
    true
}

/// Append what the collector holds under names the page does not have yet, so
/// this must run after the sections that write their own metrics.
pub(super) fn append_observability_metrics(output: &mut String) {
    let emitted_types = existing_metric_types(output);

    match std::panic::catch_unwind(|| {
        let metrics = observability::metrics();

        let mut result = String::new();
        let mut emitted_types = emitted_types;

        result.push_str("# Observability metrics from MetricsCollector\n");
        for (name, value) in Runtime::generic_observability_counters() {
            if append_metric_metadata(
                &mut result,
                &mut emitted_types,
                &name,
                "counter",
                "Fitz observability counter metric",
            ) {
                let _ = writeln!(result, "{name} {value}");
            }
        }

        result.push('\n');

        for (name, value) in metrics.export_gauges() {
            if append_metric_metadata(
                &mut result,
                &mut emitted_types,
                &name,
                "gauge",
                "Fitz observability gauge metric",
            ) {
                let _ = writeln!(result, "{name} {value}");
            }
        }

        result.push('\n');

        for (name, buckets) in metrics.export_histograms() {
            if append_metric_metadata(
                &mut result,
                &mut emitted_types,
                &name,
                "histogram",
                "Fitz observability histogram metric",
            ) {
                let sum_us = metrics.histogram_sum_us(&name).unwrap_or_default();
                append_histogram_samples(&mut result, &name, buckets, sum_us);
            }
        }

        result
    }) {
        Ok(metrics_output) => output.push_str(&metrics_output),
        Err(_) => {
            tracing::debug!("MetricsCollector not yet initialized in metrics endpoint");
        }
    }
}
