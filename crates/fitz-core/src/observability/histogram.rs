//! Latency histograms and their Prometheus text form.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// Inclusive upper bounds of the finite buckets, in milliseconds.
const BUCKET_BOUNDS_MS: [u64; 8] = [1, 5, 10, 50, 100, 500, 1_000, 5_000];

/// Histograms named `*_us` count in microseconds, all others in milliseconds.
fn is_microseconds(name: &str) -> bool {
    name.ends_with("_us")
}

/// The `le` label values of `name`'s buckets, in the unit of the histogram.
#[must_use]
pub fn histogram_le_labels(name: &str) -> [String; 9] {
    let scale = if is_microseconds(name) { 1_000 } else { 1 };
    std::array::from_fn(|index| {
        BUCKET_BOUNDS_MS
            .get(index)
            .map_or_else(|| "+Inf".to_string(), |bound| (bound * scale).to_string())
    })
}

/// A sum of observed microseconds as a number in the unit of the histogram.
#[must_use]
pub fn histogram_sum_text(name: &str, sum_us: u64) -> String {
    if is_microseconds(name) {
        sum_us.to_string()
    } else {
        format!("{}.{:03}", sum_us / 1_000, sum_us % 1_000)
    }
}

/// Append the `_bucket`, `_sum` and `_count` samples of one histogram.
pub fn append_histogram_samples(output: &mut String, name: &str, buckets: [u64; 9], sum_us: u64) {
    let mut total = 0_u64;
    for (le, count) in histogram_le_labels(name).iter().zip(buckets) {
        total += count;
        let _ = writeln!(output, "{name}_bucket{{le=\"{le}\"}} {total}");
    }
    let _ = writeln!(output, "{name}_sum {}", histogram_sum_text(name, sum_us));
    let _ = writeln!(output, "{name}_count {total}");
}

/// Simple histogram with buckets (1ms, 5ms, 10ms, 50ms, 100ms, 500ms, 1s, 5s, +inf).
pub struct Histogram {
    buckets: [AtomicU64; 9],
    sum_us: AtomicU64,
}

impl Histogram {
    pub(super) fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_us: AtomicU64::new(0),
        }
    }

    /// Record a value in milliseconds.
    pub fn observe_ms(&self, value_ms: u64) {
        self.record(value_ms, value_ms.saturating_mul(1_000));
    }

    /// Record a value in microseconds. It counts in the first bucket whose
    /// bound is not below it.
    pub fn observe_us(&self, value_us: u64) {
        self.record(value_us.div_ceil(1_000), value_us);
    }

    fn record(&self, ceiling_ms: u64, value_us: u64) {
        let bucket = BUCKET_BOUNDS_MS.partition_point(|bound| *bound < ceiling_ms);
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(value_us, Ordering::Relaxed);
    }

    /// Get all bucket counts (for Prometheus export).
    pub fn get_buckets(&self) -> [u64; 9] {
        std::array::from_fn(|index| self.buckets[index].load(Ordering::Relaxed))
    }

    /// The sum of all observations, in microseconds.
    #[must_use]
    pub fn sum_us(&self) -> u64 {
        self.sum_us.load(Ordering::Relaxed)
    }
}
