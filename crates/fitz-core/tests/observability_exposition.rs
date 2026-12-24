//! What a Prometheus server reads from the collector.

use fitz_core::observability::metrics::{GaugeShare, MetricsCollector};

fn bucket(text: &str, name: &str, le: &str) -> u64 {
    let prefix = format!("{name}_bucket{{le=\"{le}\"}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("missing {prefix} in {text}"))
        .parse()
        .expect("bucket count")
}

#[test]
fn should_export_millisecond_buckets_with_numeric_cumulative_bounds() {
    // Arrange
    let collector = MetricsCollector::new();
    collector.histogram_observe_ms("test_latency_ms", 50);
    collector.histogram_observe_ms("test_latency_ms", 500);

    // Act
    let text = collector.to_prometheus_text();

    // Assert
    assert_eq!(bucket(&text, "test_latency_ms", "50"), 1);
    assert_eq!(bucket(&text, "test_latency_ms", "500"), 2);
    assert_eq!(bucket(&text, "test_latency_ms", "+Inf"), 2);
    assert!(text.contains("\ntest_latency_ms_count 2\n"), "{text}");
}

#[test]
fn should_export_microsecond_histogram_bounds_in_microseconds() {
    // Arrange
    let collector = MetricsCollector::new();
    collector.histogram_observe_us("test_wait_us", 1_500);

    // Act
    let text = collector.to_prometheus_text();

    // Assert
    assert_eq!(bucket(&text, "test_wait_us", "1000"), 0);
    assert_eq!(bucket(&text, "test_wait_us", "5000"), 1);
}

#[test]
fn should_export_the_sum_of_a_histogram_in_its_own_unit() {
    // Arrange
    let collector = MetricsCollector::new();
    collector.histogram_observe_us("test_latency_ms", 250);
    collector.histogram_observe_ms("test_latency_ms", 2);
    collector.histogram_observe_us("test_wait_us", 250);
    collector.histogram_observe_ms("test_wait_us", 2);

    // Act
    let text = collector.to_prometheus_text();

    // Assert
    assert!(text.contains("\ntest_latency_ms_sum 2.250\n"), "{text}");
    assert!(text.contains("\ntest_wait_us_sum 2250\n"), "{text}");
}

#[test]
fn should_add_up_the_shares_of_concurrent_contributors() {
    // Arrange
    let collector = MetricsCollector::new();
    let shares: Vec<_> = (0..8)
        .map(|_| GaugeShare::new(collector.clone(), "test_total"))
        .collect();

    // Act
    std::thread::scope(|scope| {
        for share in &shares {
            scope.spawn(move || {
                for value in 0..=1_000 {
                    share.set(value);
                }
                share.set(3);
            });
        }
    });

    // Assert
    assert_eq!(collector.gauge_get("test_total"), 24);
}

#[test]
fn should_take_a_dropped_share_out_of_the_total() {
    // Arrange
    let collector = MetricsCollector::new();
    let kept = GaugeShare::new(collector.clone(), "test_total");
    let dropped = GaugeShare::new(collector.clone(), "test_total");
    kept.set(2);
    dropped.set(5);

    // Act
    drop(dropped);

    // Assert
    assert_eq!(collector.gauge_get("test_total"), 2);
}
