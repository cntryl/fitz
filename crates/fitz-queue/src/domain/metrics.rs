use fitz_core::observability::metrics::{DomainMetricSet, GaugeShare, MetricsCollector};
use std::time::Instant;

pub const METRIC_REQUESTS_TOTAL: &str = "fitz_queue_requests_total";
pub const METRIC_SUCCESS_TOTAL: &str = "fitz_queue_success_total";
pub const METRIC_FAILURE_TOTAL: &str = "fitz_queue_failure_total";
pub const METRIC_LATENCY_MS: &str = "fitz_queue_latency_ms";
pub const METRIC_READY_GAUGE: &str = "fitz_queue_ready_gauge";
pub const METRIC_DELAYED_GAUGE: &str = "fitz_queue_delayed_gauge";
pub const METRIC_INFLIGHT_GAUGE: &str = "fitz_queue_inflight_gauge";
/// Responses the actor produced but the transport could not deliver.
///
/// Success was previously recorded when the actor answered, before the
/// response was routed - so a response that never reached the client still
/// counted as a success and nothing counted the loss.
pub const METRIC_RESPONSE_ROUTE_FAILURES_TOTAL: &str = "fitz_queue_response_route_failures_total";
pub const METRIC_NOTIFY_DROPS_TOTAL: &str = "fitz_queue_notify_drops_total";
/// Failed fast-mode flush attempts. A sustained non-zero rate means accepted
/// Queue writes are outliving the configured loss window without reaching disk.
pub const METRIC_FAST_FLUSH_FAILURES_TOTAL: &str = "fitz_queue_fast_flush_failures_total";
pub const METRIC_FAMILY_FAILED_CLOSED_TOTAL: &str = "fitz_queue_family_failed_closed_total";
/// Commits of client requests restaged after Midge rejected them for a missing L0
/// slot. A sustained rate means Queue writes are outpacing L0 compaction.
pub const METRIC_L0_ADMISSION_RETRIES_TOTAL: &str = "fitz_queue_l0_admission_retries_total";
/// Commits of client requests that failed because the shared 30-second storage
/// admission budget ran out while Midge was still stalled or rejecting writes
/// for a missing L0 slot.
pub const METRIC_ADMISSION_BUDGET_EXHAUSTED_TOTAL: &str =
    "fitz_queue_admission_budget_exhausted_total";

// Operation-specific counters
pub const METRIC_ENQUEUE_TOTAL: &str = "fitz_queue_enqueue_total";
pub const METRIC_RESERVE_TOTAL: &str = "fitz_queue_reserve_total";
pub const METRIC_COMPLETE_TOTAL: &str = "fitz_queue_complete_total";
pub const METRIC_NACK_TOTAL: &str = "fitz_queue_nack_total";
pub const METRIC_RELEASE_TOTAL: &str = "fitz_queue_release_total";
pub const METRIC_EXTEND_TOTAL: &str = "fitz_queue_extend_total";
pub const METRIC_ENQUEUE_LATENCY_MS: &str = "fitz_queue_enqueue_latency_ms";
pub const METRIC_RESERVE_LATENCY_MS: &str = "fitz_queue_reserve_latency_ms";

#[derive(Clone)]
pub struct QueueMetrics {
    metrics: DomainMetricSet,
    ready: GaugeShare,
    delayed: GaugeShare,
    inflight: GaugeShare,
}

impl QueueMetrics {
    #[must_use]
    pub fn new(collector: MetricsCollector) -> Self {
        let metrics = DomainMetricSet::new(
            collector,
            METRIC_REQUESTS_TOTAL,
            METRIC_SUCCESS_TOTAL,
            METRIC_FAILURE_TOTAL,
            METRIC_LATENCY_MS,
        );
        Self {
            ready: metrics.gauge_share(METRIC_READY_GAUGE),
            delayed: metrics.gauge_share(METRIC_DELAYED_GAUGE),
            inflight: metrics.gauge_share(METRIC_INFLIGHT_GAUGE),
            metrics,
        }
    }

    #[must_use]
    pub fn record_request_start(&self) -> Instant {
        self.metrics.record_request_start()
    }

    pub fn record_success(&self, started_at: Instant) {
        self.metrics.record_success(started_at);
    }

    pub fn record_failure(&self, started_at: Instant) {
        self.metrics.record_failure(started_at);
    }

    pub fn counter_inc(&self, name: &str) {
        self.metrics.counter_inc(name);
    }

    pub fn histogram_observe_us(&self, name: &str, value_us: u64) {
        self.metrics.histogram_observe_us(name, value_us);
    }

    pub fn set_ready_messages(&self, count: usize) {
        self.ready.set(Self::usize_to_u64(count));
    }

    pub fn set_delayed_messages(&self, count: usize) {
        self.delayed.set(Self::usize_to_u64(count));
    }

    pub fn set_inflight_messages(&self, count: usize) {
        self.inflight.set(Self::usize_to_u64(count));
    }

    pub fn record_enqueue(&self, started_at: Instant) {
        self.metrics.counter_inc(METRIC_ENQUEUE_TOTAL);
        let elapsed_us = Self::elapsed_us_since(started_at);
        self.metrics
            .histogram_observe_us(METRIC_ENQUEUE_LATENCY_MS, elapsed_us);
    }

    pub fn record_reserve(&self, started_at: Instant) {
        self.metrics.counter_inc(METRIC_RESERVE_TOTAL);
        let elapsed_us = Self::elapsed_us_since(started_at);
        self.metrics
            .histogram_observe_us(METRIC_RESERVE_LATENCY_MS, elapsed_us);
    }

    pub fn record_complete(&self) {
        self.metrics.counter_inc(METRIC_COMPLETE_TOTAL);
    }

    pub fn record_nack(&self) {
        self.metrics.counter_inc(METRIC_NACK_TOTAL);
    }

    pub fn record_release(&self) {
        self.metrics.counter_inc(METRIC_RELEASE_TOTAL);
    }

    pub fn record_extend(&self) {
        self.metrics.counter_inc(METRIC_EXTEND_TOTAL);
    }

    fn elapsed_us_since(started_at: Instant) -> u64 {
        u64::try_from(started_at.elapsed().as_micros()).unwrap_or(u64::MAX)
    }

    fn usize_to_u64(value: usize) -> u64 {
        u64::try_from(value).unwrap_or(u64::MAX)
    }
}
