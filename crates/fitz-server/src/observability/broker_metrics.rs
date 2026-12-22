//! Broker metrics over OTLP, read from the same collector Prometheus scrapes.

use fitz_core::observability::metrics::{MetricKind, MetricsCollector, HISTOGRAM_BUCKET_BOUNDS};
use opentelemetry::{metrics::Meter, KeyValue};
use parking_lot::Mutex;
use std::collections::HashSet;

/// Observe every broker metric, present and future, through `meter`.
pub fn export_broker_metrics(collector: &MetricsCollector, meter: Meter) {
    let registered = Mutex::new(HashSet::new());
    let source = collector.clone();
    collector.on_new_metric(Box::new(move |kind, name| {
        if registered.lock().insert((kind, name.to_owned())) {
            register(&source, &meter, kind, name.to_owned());
        }
    }));
}

fn register(collector: &MetricsCollector, meter: &Meter, kind: MetricKind, name: String) {
    let collector = collector.clone();
    match kind {
        MetricKind::Counter => {
            meter
                .u64_observable_counter(name.clone())
                .with_callback(move |observer| {
                    observer.observe(collector.counter_get(&name), &[]);
                })
                .build();
        }
        MetricKind::Gauge => {
            meter
                .u64_observable_gauge(name.clone())
                .with_callback(move |observer| {
                    observer.observe(collector.gauge_get(&name), &[]);
                })
                .build();
        }
        // The collector keeps bucket counts only, so export them as the
        // Prometheus endpoint does: cumulative buckets and a count.
        MetricKind::Histogram => {
            let buckets = collector.clone();
            let bucket_name = name.clone();
            meter
                .u64_observable_counter(format!("{name}_bucket"))
                .with_callback(move |observer| {
                    let Some(counts) = buckets.histogram_get_buckets(&bucket_name) else {
                        return;
                    };
                    let mut total = 0;
                    for (bound, count) in HISTOGRAM_BUCKET_BOUNDS.iter().zip(counts) {
                        total += count;
                        observer.observe(total, &[KeyValue::new("le", *bound)]);
                    }
                })
                .build();
            meter
                .u64_observable_counter(format!("{name}_count"))
                .with_callback(move |observer| {
                    if let Some(counts) = collector.histogram_get_buckets(&name) {
                        observer.observe(counts.iter().sum(), &[]);
                    }
                })
                .build();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

    #[test]
    fn should_export_every_metric_whenever_it_first_appears() {
        // Arrange
        let collector = MetricsCollector::new();
        collector.counter_inc("fitz_before_total");
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();

        // Act
        export_broker_metrics(&collector, provider.meter("fitz"));
        collector.gauge_set("fitz_after", 3);
        collector.histogram_observe_ms("fitz_after_ms", 4);
        provider.force_flush().expect("flush metrics");

        // Assert
        let resources = exporter.get_finished_metrics().expect("metrics");
        let names: HashSet<&str> = resources
            .iter()
            .flat_map(opentelemetry_sdk::metrics::data::ResourceMetrics::scope_metrics)
            .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
            .map(opentelemetry_sdk::metrics::data::Metric::name)
            .collect();
        for expected in [
            "fitz_before_total",
            "fitz_after",
            "fitz_after_ms_bucket",
            "fitz_after_ms_count",
        ] {
            assert!(
                names.contains(expected),
                "{expected} missing from {names:?}"
            );
        }
    }
}
