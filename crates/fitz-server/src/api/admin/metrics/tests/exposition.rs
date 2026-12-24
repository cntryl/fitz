//! The page follows the Prometheus text format.

use super::*;
use std::collections::BTreeMap;

fn lines_starting(metrics: &str, prefix: &str) -> usize {
    metrics
        .lines()
        .filter(|line| line.starts_with(prefix))
        .count()
}

/// Put every counter that the server also writes by hand into the collector.
/// It adds nothing, because the collector is shared by the whole test process
/// and health tests read these counters.
fn record_hand_written_counters() {
    let collector = crate::boot::observability::metrics();
    for name in [
        "fitz_notice_unsubscribes_total",
        "fitz_lease_forced_releases_total",
        "fitz_lease_acquire_timeouts_total",
        "fitz_kv_rollbacks_total",
        "fitz_queue_redeliveries_total",
        "fitz_rpc_response_drops_total",
        "fitz_schedule_response_drops_total",
        "fitz_stream_notify_drops_total",
        "fitz_router_backpressure_total",
        "fitz_transport_dropped_messages_total",
    ] {
        collector.counter_add(name, 0);
    }
}

#[test]
fn should_export_every_metric_line_once() {
    // Arrange
    let runtime = runtime_with_preloaded_schedule_metrics();
    record_hand_written_counters();

    // Act
    let metrics = generate_prometheus_metrics(&runtime);

    // Assert
    let mut seen = BTreeMap::new();
    for line in metrics.lines() {
        let key = if line.starts_with("# TYPE ") {
            line.rsplit_once(' ').map(|(key, _)| key)
        } else if line.starts_with('#') {
            None
        } else {
            line.rsplit_once(' ').map(|(key, _)| key)
        };
        if let Some(key) = key {
            *seen.entry(key.to_string()).or_insert(0) += 1;
        }
    }
    seen.retain(|_, count| *count > 1);
    assert!(seen.is_empty(), "duplicated: {seen:?}");
    assert_eq!(
        lines_starting(&metrics, "fitz_notice_unsubscribes_total "),
        1
    );
}

#[test]
fn should_export_lease_latency_as_prometheus_buckets() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    crate::observability::metrics().histogram_observe_ms("fitz_lease_latency_ms", 3);

    // Act
    let metrics = generate_prometheus_metrics(&runtime);

    // Assert
    let buckets: Vec<_> = metrics
        .lines()
        .filter(|line| line.starts_with("fitz_lease_latency_ms") && line.contains("le=\""))
        .collect();
    assert_ne!(buckets, Vec::<&str>::new());
    for line in buckets {
        let bound = line.split('"').nth(1).expect("bound");
        assert!(
            line.split(['{', '}']).next() == Some("fitz_lease_latency_ms_bucket")
                && bound.parse::<f64>().is_ok(),
            "{line}"
        );
    }
}

#[test]
fn should_type_structured_histogram_samples_as_histogram() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    crate::observability::metrics().histogram_observe_ms("fitz_lease_latency_ms", 3);
    let metrics = generate_prometheus_metrics(&runtime);

    // Act
    let samples = structured_samples(&metrics, None);

    // Assert
    let kinds: BTreeSet<_> = samples
        .iter()
        .filter(|sample| sample.name.starts_with("fitz_lease_latency_ms_"))
        .map(|sample| (sample.name.as_str(), sample.kind.as_str()))
        .collect();
    assert_eq!(
        kinds,
        BTreeSet::from([
            ("fitz_lease_latency_ms_bucket", "histogram"),
            ("fitz_lease_latency_ms_count", "histogram"),
            ("fitz_lease_latency_ms_sum", "histogram"),
        ])
    );
}

/// A key count that the broker does not have must not read as zero.
#[test]
fn should_not_export_a_kv_key_count() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));

    // Act
    let metrics = generate_prometheus_metrics(&runtime);

    // Assert
    assert!(!metrics.contains("fitz_kv_keys_total"));
}
