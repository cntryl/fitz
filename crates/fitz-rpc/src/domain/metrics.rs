use fitz_core::observability::metrics::{DomainMetricSet, GaugeShare, MetricsCollector};
use std::time::Instant;

pub const METRIC_REQUESTS_TOTAL: &str = "fitz_rpc_requests_total";
pub const METRIC_SUCCESS_TOTAL: &str = "fitz_rpc_success_total";
pub const METRIC_FAILURE_TOTAL: &str = "fitz_rpc_failure_total";
/// Calls whose caller cancelled them or disconnected before the final answer.
pub const METRIC_CANCELLED_TOTAL: &str = "fitz_rpc_cancelled_total";
/// How often a call found no room in the outbound queue of a worker with credit.
pub const METRIC_WORKER_QUEUE_FULL_TOTAL: &str = "fitz_rpc_worker_queue_full_total";
pub const METRIC_LATENCY_MS: &str = "fitz_rpc_latency_ms";
pub const METRIC_WORKERS_GAUGE: &str = "fitz_rpc_workers_gauge";
pub const METRIC_PENDING_GAUGE: &str = "fitz_rpc_pending_gauge";
pub const METRIC_RESPONSE_DROPS_TOTAL: &str = "fitz_rpc_response_drops_total";
/// Incremented once per route family whose handler panics and fails closed.
/// Non-fatal and scoped to that family only (see
/// `FamilyActorPoolRuntime::is_family_running`) — this is the only
/// operator-visible signal for a permanently degraded realm, since a
/// per-family failure deliberately does not flip domain-wide health/liveness.
pub const METRIC_FAMILY_FAILED_CLOSED_TOTAL: &str = "fitz_rpc_family_failed_closed_total";

#[derive(Clone)]
pub struct RpcMetrics {
    metrics: DomainMetricSet,
    workers: GaugeShare,
    pending: GaugeShare,
    /// The older name of the pending-request gauge.
    legacy_pending: GaugeShare,
}

impl RpcMetrics {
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
            workers: metrics.gauge_share(METRIC_WORKERS_GAUGE),
            pending: metrics.gauge_share(METRIC_PENDING_GAUGE),
            legacy_pending: metrics.gauge_share("rpc_pending_requests"),
            metrics,
        }
    }

    pub fn record_request(&self) {
        self.metrics.counter_inc(METRIC_REQUESTS_TOTAL);
    }

    /// Count a call that ingress ends with an error.
    pub fn record_refused_request(&self, received_at: Instant) {
        self.record_request();
        self.record_failure(received_at);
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

    pub fn counter_add(&self, name: &str, amount: u64) {
        self.metrics.counter_add(name, amount);
    }

    pub fn histogram_observe_us(&self, name: &str, value_us: u64) {
        self.metrics.histogram_observe_us(name, value_us);
    }

    pub fn set_worker_count(&self, count: usize) {
        self.workers.set(count as u64);
    }

    pub fn set_pending_request_count(&self, count: usize) {
        self.pending.set(count as u64);
        self.legacy_pending.set(count as u64);
    }
}
